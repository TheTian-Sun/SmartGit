# SmartGit SDD 测试用例规范（Test Plan & Acceptance Matrix）

本测试规范与 [SPEC.md](file:///home/sun/learn/SmartGit/specs/SPEC.md) 一一对应。所有研发模块必须先满足对应单元测试与集成/端到端测试用例，方可进入下一里程碑。

---

## 一、单元测试与模块契约测试（`go test -race ./internal/...`）

### 1. `internal/gitproto` — Git 协议解析与能力注入

| 用例 ID | 测试目标 | 输入与前置条件 | 断言与验收标准 |
| :--- | :--- | :--- | :--- |
| **TC-PROTO-01** | pkt-line 编解码正确性 | 编码普通数据行、空行、`flush(0000)`、`delim(0001)`、`response-end(0002)` 及超长边界报文（65516 B） | 解码结果与原始字节完全一致；非法长度头（如 `0003`、非十六进制）返回明确解析错误 |
| **TC-PROTO-02** | Protocol v2 `fetch` 规范化 Cache Key | 构造 2 个 `fetch` 请求：相同 `want`/`have`/`filter` 但顺序不同 | 解析出的 `Command == "fetch"`，且生成的规范化 Cache Key 完全相同；改变任一 `want`/`have`/`filter` 后 Key 必然不同 |
| **TC-PROTO-03** | 能力宣告注入 `bundle-uri` | 模拟源站 `/info/refs` 响应（不含 `bundle-uri` 与已含 `bundle-uri` 两种情况） | 不含时正确注入 `bundle-uri` 行且 pkt-line 长度合法；已含时不重复注入 |
| **TC-PROTO-04** | 车道自动分类 | 输入 `ls-refs`、`git-receive-pack`、带 `have` 的增量 `fetch`、无 `have` 的全量 `fetch` | `ls-refs` 与 `receive-pack` 判为 **P0**；带 `have` 的小增量判为 **P1**；无 `have` 全量判为 **P2** |

### 2. `internal/sparse` — 稀疏路径匹配与 Profile 打包

| 用例 ID | 测试目标 | 输入与前置条件 | 断言与验收标准 |
| :--- | :--- | :--- | :--- |
| **TC-SPARSE-01** | Cone/前缀路径匹配准确性 | 含 1,000 个文件的树清单；查询 `["services/pay", "Makefile"]` | 精确命中 `services/pay/**` 与根目录 `Makefile`，不误命中 `services/payment-v2/**` 或 `other/Makefile` |
| **TC-SPARSE-02** | `profile_hash` 确定性 | 输入 `["b/c", "a/", "a"]` 与 `["a", "b/c/"]` | 归一化去重排序后产出完全一致的 `profile_hash` |
| **TC-SPARSE-03** | Sparse Profile zstd 打包与解包校验 | 将 500 个随机内容文件打包为 Sparse Archive 并解包，另构造 1 个篡改 1 字节的损坏包 | 正常包解包后文件数、路径、权限、SHA-256 100% 一致；损坏包触发校验失败并拒绝写入目标目录 |

### 3. `internal/cas` — 不可变内容寻址缓存与安全淘汰

| 用例 ID | 测试目标 | 输入与前置条件 | 断言与验收标准 |
| :--- | :--- | :--- | :--- |
| **TC-CAS-01** | 写入校验与幂等去重 | 并发 32 goroutine 写入同一 Blob，另写入 1 个内容与声明 SHA 不符的坏数据 | 并发写入无 race 且落盘内容完整、文件权限为 `0444`；坏数据被拒绝且不留残留临时文件 |
| **TC-CAS-02** | 批量 zstd 流编解码 | 打包 200 个不同大小的 Blob（含 0 字节空文件、1 MB 大文件）写入响应流再解码写入客户端 CAS | 所有 200 个 Blob 均精确落盘且 SHA 校验通过，压缩后字节数显著小于原始文本总和 |
| **TC-CAS-03** | 活跃租约保护下的 LRU 淘汰 | 设置 CAS 上限 10 MB，写入 12 个 1 MB Blob，对最老的 3 个 Blob 施加活跃 Job 租约后触发 GC | 淘汰后总容量回落到水位以内；**被租约锁定的 3 个最老 Blob 必须全部存活**；未锁定老对象按 LRU 被清理；释放租约后再次 GC 可正常回收 |
| **TC-CAS-04** | 只读硬链接防污染 | 通过只读硬链接物化文件至工作区，尝试以普通权限覆写该文件 | 覆写失败（Permission Denied），且 CAS 源文件 SHA 保持不变 |

### 4. `internal/singleflight` — 文件型流式广播缓存

| 用例 ID | 测试目标 | 输入与前置条件 | 断言与验收标准 |
| :--- | :--- | :--- | :--- |
| **TC-SF-01** | 高并发合并与流式零等待广播 | 100 个并发 Follower 同时请求同一 Key；Producer 缓慢生成 8 MB 数据（每 50ms 写 512 KB） | Producer 仅执行 **1 次**；Follower 在 Producer 完成前即收到首块数据（验证流式而非全量缓冲）；100 个 Follower 读到的 8 MB 数据 SHA-256 100% 一致 |
| **TC-SF-02** | 完成后命中持久化缓存 | 上述完成后第 101 个请求再次访问同一 Key | 直接命中落盘缓存，Producer 调用计数仍为 1 |
| **TC-SF-03** | 生产者失败传播与重试恢复 | Producer 写到一半返回 I/O 错误 | 所有等待中的 Follower 均收到错误且无死锁/挂起；临时文件被清理；下一次新请求可重新触发 Producer 并成功 |

### 5. `internal/qos` — 三车道带宽隔离与熔断

| 用例 ID | 测试目标 | 输入与前置条件 | 断言与验收标准 |
| :--- | :--- | :--- | :--- |
| **TC-QOS-01** | P2 满载时 P0 保底抢占 | 全局总带宽限速 20 MB/s（P0=25%/5MB/s, P1=55%, P2=20%）；先启动 10 条 P2 大流打满带宽，再并发注入 P0 请求 | P0 实测吞吐 $\ge 4.5\text{ MB/s}$ 且单次 100 KB P0 请求耗时 `< 100ms`，不被 P2 饿死 |
| **TC-QOS-02** | 闲时带宽借用 | 无 P0/P1 流量时仅启动 P1 流量（总上限 20 MB/s） | P1 可借用空闲带宽跑出 $> 16\text{ MB/s}$（突破 55% 静态基线） |
| **TC-QOS-03** | 过载熔断与 Jitter Retry-After | 并发数超过设定阈值时继续发送 P2 请求与 P0 请求 | P2 触发熔断返回 `503` 且携带带抖动的 `Retry-After`；P0 请求仍正常放行 |

### 6. `internal/router` — 热冷仓库分层路由

| 用例 ID | 测试目标 | 输入与前置条件 | 断言与验收标准 |
| :--- | :--- | :--- | :--- |
| **TC-ROUTER-01** | 热点仓库自动识别与全活扩散 | 5 台 L2 Edge，30 个仓库；按 Zipf 分布向 3 个热点仓灌入 85% 流量 | 3 个热点仓自动晋升为 `Tier-0 Hot`，请求均匀分散到全部 **5 台 Edge**（偏差 < 15%）；其余 27 个冷仓严格固定路由到各自一致性哈希对应的 **2 台 Edge** |
| **TC-ROUTER-02** | 节点宕机平滑摘除 | 摘除 1 台 Edge 节点 | 热仓流量自动在剩余 4 台均衡；冷仓仅影响映射到故障节点的少量仓库，其余仓库路由不变 |

### 7. `internal/p2p` — AZ 感知分片 P2P 分发

| 用例 ID | 测试目标 | 输入与前置条件 | 断言与验收标准 |
| :--- | :--- | :--- | :--- |
| **TC-P2P-01** | 多节点冷启 L2 种子流量收敛 | 1 个 L2 Seed（托管 16 MB 文件，切分为 256 KB × 64 分片）+ 同 AZ 内 **20 个并发冷启 L1 Peer** | 所有 20 个 Peer 完整下载且整包 SHA-256 一致；**L2 Seed 总出口流量 $\le 3 \times 16\text{ MB}$（远低于 20× = 320 MB）**，其余流量由 Peer 间互传完成 |
| **TC-P2P-02** | AZ 亲和优先调度 | 注册 `az-1` 与 `az-2` 两批 Peer，`az-1` 新节点请求分片列表 | Tracker 优先返回同属 `az-1` 的 Peer，避免跨 AZ 流量 |
| **TC-P2P-03** | 恶意/损坏 Peer 容错与断点续传 | 某 Peer 返回篡改分片或中途断开连接 | 下载器校验分片 SHA-256 失败后自动拉黑该 Peer 并切换健康 Peer/L2 回退，已成功分片不重复下载，最终任务成功 |

---

## 二、集成与端到端测试（`go test -race -tags=e2e ./tests/e2e/...`）

测试框架将在本地启动 **真实 `git-http-backend` Origin 服务器** + **L2 Sync / L2 Edge（多实例）** + **多个独立 L1 守护进程**，执行真实 `git` 二进制与 `smartgit-l1` CLI 验证：

| 用例 ID | 测试场景 | 执行步骤 | 核心验收标准 |
| :--- | :--- | :--- | :--- |
| **E2E-01** | **只读 CI 极速物化：冷机 + 热机跨 Job 复用** | 1. 构造含 5 个子模块、多历史提交的测试大仓<br>2. 冷机执行 `smartgit-l1 materialize --paths "mod-a,common"`<br>3. 源站推送仅修改 `mod-a` 中 2 个文件的新 Commit，L2 同步<br>4. 同一台机器（热机）再次 `materialize` 新 Commit | 1. 工作区精确仅包含 `mod-a` 与 `common` 文件，内容与 `git show` 100% 一致<br>2. 在工作区执行真实 `git rev-parse HEAD` 与 `git status --short` 均成功且工作树干净<br>3. 第二次热机同步的 **L1 CAS 命中率 $\ge 95\%$**，网络传输量仅约 2 个变更文件大小 |
| **E2E-02** | **只读物化工作区的按需透明回补** | 在 E2E-01 物化的稀疏工作区中，执行 `git checkout HEAD -- mod-b/readme.txt`（未提前声明的稀疏外文件） | 通过轻量 `.git` 的本地 L1 promisor 透明拉取缺失对象并成功检出该文件 |
| **E2E-03** | **标准 `git` CLI 透明代理：读写机器切分支、改代码、写透推送与读己之写** | 1. 机器 A 配置 `url.insteadOf` 指向 L1，执行标准 `git clone --filter=blob:none --sparse`<br>2. 执行 `git sparse-checkout set mod-a`，切换新分支 `git checkout -b ci/auto-fix`，修改代码并 `git commit` + `git push origin ci/auto-fix`<br>3. 立即在另一台机器 B 上拉取 `ci/auto-fix`（分别测试 `materialize` 和标准 `git fetch`） | 1. Push 成功透传至真实 Origin 源站<br>2. 机器 B 在 **< 2s** 内立即读到机器 A 刚推送的 Commit 内容（强一致 Read-Your-Own-Writes）<br>3. 切分支与拉取全程仅传输必要 Blob，不拉取无用历史大文件 |
| **E2E-04** | **读写隔离：P2 洪峰下的 P0 写操作保障** | 启动 30 个并发冷机 P2 大流压满 L2 限速带宽（如 10 MB/s），同时在读写机器执行 `git push` 与 `refs` 查询 | 即使 P2 满载限流，P0 `push` 与 `refs` 均在预期低延迟内成功完成，无超时失败 |
| **E2E-05** | **无压缩叠加 & 断点续传端到端校验** | 1. 抓包/检查 L2 响应头（带 `Accept-Encoding: gzip` 请求）<br>2. 模拟下载 Profile 到 50% 时强制断连再恢复 | 1. 响应头无 `Content-Encoding: gzip`（禁止二次压缩）<br>2. 恢复后仅请求剩余 50% Range 字节，总校验通过 |
| **E2E-06** | **并发 GC / 租约安全测试** | 20 个只读/读写任务并发物化与校验期间，后台强制高频触发 L1 低水位 LRU GC | 全程 **0 报错**，所有任务工作区文件完整无损 |

---

## 三、高并发仿真压测用例（`smartgit-bench`）

用于量化验证 **热点倾斜 + 部分文件 + 冷热混合 + P2P** 在极限并发下的带宽收敛能力：

| 压测 ID | 仿真拓扑与负载模型 | 对比基线 | 验收指标 |
| :--- | :--- | :--- | :--- |
| **BENCH-01** | **多仓热点倾斜 + 并发千级/万级虚拟 CI 任务**<br>- 20 个仓库（2 个热点仓占 85% 请求，单热仓 200 MB～500 MB）<br>- 1,000～10,000 虚拟 CI 任务（95% 只读稀疏 5% 文件，5% 读写切分支推送）<br>- 模拟 70% 热机 / 30% 冷机 + 10 个虚拟 L1 P2P 节点 | 直连 Origin 浅克隆 vs L1+L2 无 P2P vs L1+L2+P2P | 1. **Origin 出口流量**与并发数无关（$\le 1\times$ 同步量）<br>2. **L2 总出口带宽**较直连浅克隆下降 **> 95%（20×～100×+）**<br>3. 热机任务就绪 **P99 < 1s**，冷机 P2P 显著压降 L2 种子流量，P0 读写零超时 |
