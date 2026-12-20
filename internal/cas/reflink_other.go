//go:build !linux

package cas

import (
	"errors"
	"os"
)

var errReflinkUnsupported = errors.New("reflink unsupported on this platform")

func tryReflink(srcPath, destPath string, perm os.FileMode) error {
	return errReflinkUnsupported
}
