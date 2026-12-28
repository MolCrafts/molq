//go:build !windows

package transport

import (
	"os"
	"os/exec"
	"syscall"
)

func configureCommand(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
}

func nonBlockingFileFlag() int { return syscall.O_NONBLOCK }

// keepOwner gives a new file the owner and group of the one it replaces, where
// the account may, and returns its mode. Another group gets no more than others
// have.
func keepOwner(name string, replaced os.FileInfo) os.FileMode {
	mode := replaced.Mode().Perm()
	owner, ok := replaced.Sys().(*syscall.Stat_t)
	if !ok || os.Chown(name, int(owner.Uid), int(owner.Gid)) == nil || os.Chown(name, -1, int(owner.Gid)) == nil {
		return mode
	}
	return mode&^0o070 | mode&0o007<<3
}
