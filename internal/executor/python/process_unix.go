//go:build unix

package python

import (
	"os"
	"syscall"
)

// ownGroup puts the worker in its own process group, so that killTree reaches
// its children and Ctrl-C does not.
func ownGroup() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setpgid: true} }

func killTree(p *os.Process) error { return syscall.Kill(-p.Pid, syscall.SIGKILL) }

// killOrphans kills what outlived p, which has exited.
func killOrphans(p *os.Process) {
	_ = killTree(p) // fails when nothing did, which is the normal case
}
