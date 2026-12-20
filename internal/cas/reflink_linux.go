//go:build linux

package cas

import (
	"os"
	"syscall"
)

const ioctlFICLONE = 0x40049409

func tryReflink(srcPath, destPath string, perm os.FileMode) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer src.Close()

	dst, err := os.OpenFile(destPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}

	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, dst.Fd(), ioctlFICLONE, src.Fd())
	closeErr := dst.Close()
	if errno != 0 {
		_ = os.Remove(destPath)
		return errno
	}
	if closeErr != nil {
		_ = os.Remove(destPath)
		return closeErr
	}
	if err := os.Chmod(destPath, perm); err != nil {
		_ = os.Remove(destPath)
		return err
	}
	return nil
}
