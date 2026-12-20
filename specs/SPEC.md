# SmartGit SDD 系统规范（Specification v2.0）

## 1. 系统边界与设计不变量（Invariants）

SmartGit 面向 **CI 流水线 10,000+ 独立机器并发、数十个仓库（热点高度倾斜）、每机访问部分文件、95%+ 只读与 <5% 读写推送分离** 场景，必须严格满足以下核心不变量：

1. **源站零放大不变量（Origin Protection）**：无论集群内并发拉取机器数为 10 还是 10,000，每个仓库对 Origin 的同步带宽恒定为 $\le 1\times$ 单流增量同步（只读请求永不穿透打爆源站）。
2. **不可变对象完整性不变量（Content Integrity）**：所有 CAS Blob、Tree Manifest 与 P2P Chunk 均以密码学哈希（Git SHA-1/SHA-256 或 Chunk SHA-256）校验；任何校验失败的分片必须丢弃并自动回退拉取，绝不污染本地缓存或工作区。
3. **只读缓存防污染不变量（CAS Anti-Corruption）**：L1 持久化 CAS 中的对象权限强制为 `0444`；只读模式物化采用 Reflink 或只读硬链接；读写模式严禁对 CAS 建立可写硬链接（仅允许 Reflink 或独立拷贝）。
4. **安全淘汰不变量（Lease-Safe Eviction）**：L1 高水位 LRU 淘汰仅在无活跃 Job 租约引用对应对象/Epoch 时执行，并发运行的 CI 任务绝不因后台清理报缺失文件或 `fatal: bad object`。
5. **读写隔离与强一致不变量（RW Isolation & RYOW）**：
   - 读写机器的 `git push`、切分支元数据与控制面请求强制走 **P0 保底车道**，在 P2 大流量打满时仍保证低延迟；
   - `git push` 采用 Write-Through 透传源站，成功后同步刷新 L2 Leader 并广播失效至 L2 Edge，保证下游机器立刻可读（Read-Your-Own-Writes）。
6. **禁止二次压缩不变量（No Double Compression）**：对 `application/x-git-upload-pack-result`、`application/x-git-bundle` 及 `application/zstd` 响应严禁叠加 HTTP `gzip/deflate`。

---

## 2. 核心接口与协议规范

### 2.1 L2 Edge HTTP/2 API（面向 L1 客户端）

| 接口 | 方法与路径 | 车道 | 说明与缓存语义 |
| :--- | :--- | :--- | :--- |
| **稀疏目录清单** | `GET /v1/repos/{repo}/trees/{sha}?paths=...` | P0 | 返回匹配 `paths` 的文件清单 JSON（`path, mode, blob_sha, size`）及 `profile_hash`；`Cache-Control: public, max-age=31536000, immutable` |
| **批量 Blob 拉取** | `POST /v1/repos/{repo}/blobs/batch` | P1 | 请求体为 JSON `{"shas": ["..."]}`；响应为 `application/zstd` 压缩的帧流（`[40B hex sha][8B uint64 len][raw bytes]` 循环），单批上限 500 个 SHA 或 32 MB |
| **Sparse Profile 静态包** | `GET /v1/repos/{repo}/profiles/{sha}/{profile_hash}` | P2 | 支持 `Accept-Ranges: bytes` 与 `Range` 断点续传；当同一 `(repo, sha, profile_hash)` 命中高频阈值时通过文件型 Singleflight 流式构建并注册到 P2P |
| **Ref 快捷查询** | `GET /v1/repos/{repo}/refs/{ref}` | P0 | 返回分支/标签对应的最新 `commit_sha`（内存 1～2s TTL + 写透主动失效） |
| **标准 Git Smart HTTP** | `GET /{repo}.git/info/refs`, `POST /{repo}.git/git-upload-pack`, `POST /{repo}.git/git-receive-pack` | 动态判定 | Protocol v2 透明代理：自动注入 `bundle-uri`；`ls-refs` 走 P0；小增量 `fetch` 走 P1 + Singleflight Tee 流式广播；大拉取走 P2 并受熔断保护；`git-receive-pack` 走 P0 写透网关 |
| **Ref 失效事件流** | `GET /v1/events/refs` | P0 | SSE（Server-Sent Events）实时推送仓库 Ref 更新与热点切换事件 |
| **P2P Tracker API** | `POST /v1/p2p/announce`, `GET /v1/p2p/peers?chunk_id=...&az=...` | P0 | L1 上报本机持有的分片并查询同 AZ 优先的 Peer 列表 |
| **可观测性指标** | `GET /metrics` | P0 | 输出源站/L2/P2P 字节计数、L1/L2 命中率、Singleflight 合并比、三车道限流计数与延迟直方图 |

### 2.2 L1 双模式客户端契约（`smartgit-l1`）

#### 模式一：极速物化 CLI（只读 CI 推荐模式）
```bash
smartgit-l1 materialize \
  --repo <repo_name> \
  --sha <commit_sha_or_ref> \
  --paths "services/pay,libs/common,Makefile" \
  --dest /workspace/job-123 \
  --mode ro
```
* **行为规范**：
  1. 向 L2 Edge 获取稀疏目录清单（若传分支名先经 P0 解析为确定 SHA）。
  2. 将清单中的所有 `blob_sha` 与本机持久化 CAS（`<cache_dir>/cas/blobs/`）比对，仅计算缺失差集。
  3. 缺失总字节数 `< P2P阈值`（默认 4 MB）走 `POST /blobs/batch` 批量拉取；`>= P2P阈值` 优先查询 P2P Tracker 从同 AZ Peer 拉取 Profile/大文件分片，失败自动回退 L2 Range 下载（支持断点续传）。
  4. 按 Reflink → 只读硬链接（`0444`）→ 拷贝顺序物化到 `--dest`。
  5. 在 `--dest/.git` 注入 **轻量 Git 骨架**（包含正确 `HEAD`、`.git/info/sparse-checkout`、索引 `index`、指向 L1 本地代理的 `promisor` 远程配置），确保以下命令开箱可用：
     - `git rev-parse HEAD` 返回精确 `commit_sha`；
     - `git status --short` 返回干净工作树（无误报未跟踪/修改文件）；
     - `git diff` / `git log -n 1` / 按需访问稀疏外文件可经本机 L1 代理透明回补。

#### 模式二：标准 `git` CLI 透明代理（读写与通用兼容模式）
* `smartgit-l1 daemon --listen 127.0.0.1:7878 --l2 <edge_url> --cache-dir <dir> --az <az>`
* 客户端仅需配置：
  ```bash
  git config --global url."http://127.0.0.1:7878/".insteadOf "http://origin-git/"
  ```
* **行为规范**：
  - 透明拦截 `git clone --filter=blob:none --sparse`、`git fetch`、`git checkout <branch>`、`git push`。
  - 节点内并发相同拉取经 Singleflight 合并；缺失 Blob 优先命中本机 L1 CAS，未命中则批量向 L2 拉取并回填本机 CAS。
  - `git push` 经 L1 → L2 Write-Through 网关直推源站，返回成功后本机 L1 与 L2 缓存立即可见新提交。

---

## 3. 核心算法与模块契约

### 3.1 `internal/gitproto`（Git pkt-line & Protocol v2）
* 严格遵循 Git `protocol-v2.txt` 帧格式：4 位十六进制长度前缀、`0000` (flush-pkt)、`0001` (delim-pkt)、`0002` (response-end-pkt)。
* 能准确提取 `command=`（`ls-refs`/`fetch`/`bundle-uri`）、`want` 列表、`have` 列表、`filter` 参数，生成确定性规范化 Cache Key（排序去重后 SHA-256）。

### 3.2 `internal/singleflight`（文件型流式广播 Tee Cache）
* 同一 Key 并发到达 $N$ 个调用方时，仅启动 1 个 `Producer` 写入临时文件。
* 所有 `Follower` 在 `Producer` 写入首块后立即从 offset 0 并发流式读取（无需等生产完成），内存占用恒为 $O(1)$（不随 Packfile 体积增长）。
* 生产成功后原子落盘至 LRU 缓存；生产失败时向所有等待的 Follower 传播错误并清理临时文件。

### 3.3 `internal/qos`（三车道分层令牌桶与熔断）
* 支持全局带宽上限 `TotalBytesPerSec` 与三车道配额（默认 P0=25%、P1=55%、P2=20%）。
* **闲时借用 + 忙时抢占**：无 P0 流量时 P1/P2 可借用空闲带宽；一旦 P0 流量到达，P0 必须在 1 个调度周期内抢回保底带宽。
* 支持最大并发信号量与过载熔断：超载时拒绝 P2 流量并返回 `503 Service Unavailable` + 含随机抖动的 `Retry-After`。

### 3.4 `internal/router`（热冷仓库分层路由）
* 基于滑动窗口统计各仓库 QPS 与出口带宽，自动将 Top-K（或超过阈值占比）仓库标记为 `Tier-0 Hot`。
* `Tier-0 Hot` 路由策略：在全部健康 L2 Edge 节点间轮询/最小连接数均衡（消除单节点热点）。
* `Tier-1 Cold` 路由策略：基于 `repo_id` 的虚拟节点一致性哈希，固定映射到 2 个 Edge 副本。

### 3.5 `internal/p2p`（AZ 感知分片 P2P 互传）
* 文件/Profile 按固定块大小（默认 4 MB，测试可配 64 KB）切片，生成 `ChunkManifest`（含每个分片的 SHA-256）。
* Tracker 优先返回同 `az` 的健康 Peer；客户端采用 Rarest-First 并发拉取，单 Peer 失败自动切换其他 Peer 或回退 L2 Seed。
* 同时支持 `StaticHTTPProxy` 配置，无缝对接外部 Dragonfly/CDN。
