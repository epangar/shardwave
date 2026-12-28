package main

import (
	"os/exec"
	"testing"
)

// interrupt kills c: Windows has no signal that asks a process to stop.
func interrupt(t *testing.T, c *command) {
	t.Helper()
	c.kill(t)
}

// trackDescendants does nothing: a process here cannot inherit a pipe that it
// does not know about.
func trackDescendants(*testing.T, *exec.Cmd) (awaitAllGone func()) { return func() {} }
