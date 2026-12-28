//go:build !windows

package client

import (
	"os/exec"
	"syscall"
)

// ownProcessGroup keeps the signals of the terminal away from the process.
func ownProcessGroup(cmd *exec.Cmd) { cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} }
