//go:build darwin || linux

package adapterhost

import (
	"os/exec"
	"syscall"
)

// Only the dedicated media producer owns a process group. A transport helper
// must not keep media pipes open or keep capturing after a forced shutdown.
func producerCommand(path string) *exec.Cmd {
	cmd := exec.Command(path)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return cmd
}

func terminateProducerGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr != nil && cmd.SysProcAttr.Setpgid && cmd.SysProcAttr.Pgid == 0 &&
		cmd.Process.Pid > 1 && cmd.Process.Signal(syscall.Signal(0)) == nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
}
