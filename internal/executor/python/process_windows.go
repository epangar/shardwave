package python

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"syscall"
)

// ownGroup puts the worker in its own process group, so that Ctrl-C does not
// reach it.
func ownGroup() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP}
}

// killTree uses taskkill because Windows does not kill children with their parent.
func killTree(p *os.Process) error {
	err := exec.CommandContext(context.Background(), "taskkill", "/T", "/F", "/PID", strconv.Itoa(p.Pid)).Run() //nolint:gosec // the only variable is a pid
	if err != nil {
		return p.Kill()
	}
	return nil
}

// killOrphans does nothing: the pid is released, so it may already belong to an
// unrelated process. A worker exits by itself when it loses its connection.
func killOrphans(*os.Process) {}
