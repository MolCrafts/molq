package client

import (
	"os/exec"
	"syscall"
)

// ownProcessGroup keeps the signals of the console away from the process.
func ownProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}
