package csi

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"strings"

	utilexec "k8s.io/utils/exec"
)

// SafeFormatAndMount probes the device again and may run mkfs if that probe
// finds no signature. Once staging has identified a filesystem on this device,
// allow the ordinary check and mount but refuse a later request to format it.
type existingFilesystemExec struct {
	utilexec.Interface
	device string
	format string
}

func (e existingFilesystemExec) Command(name string, args ...string) utilexec.Cmd {
	if strings.HasPrefix(filepath.Base(name), "mkfs.") {
		return e.refuseFormat()
	}
	return e.Interface.Command(name, args...)
}

func (e existingFilesystemExec) CommandContext(ctx context.Context, name string, args ...string) utilexec.Cmd {
	if strings.HasPrefix(filepath.Base(name), "mkfs.") {
		return e.refuseFormat()
	}
	return e.Interface.CommandContext(ctx, name, args...)
}

func (e existingFilesystemExec) refuseFormat() utilexec.Cmd {
	return refusedFormatCommand{fmt.Errorf("refusing to format %s: an earlier probe identified %q", e.device, e.format)}
}

// A refused command never constructs or starts a process.
type refusedFormatCommand struct{ err error }

func (c refusedFormatCommand) Run() error                         { return c.err }
func (c refusedFormatCommand) Start() error                       { return c.err }
func (c refusedFormatCommand) Wait() error                        { return c.err }
func (c refusedFormatCommand) Output() ([]byte, error)            { return nil, c.err }
func (c refusedFormatCommand) CombinedOutput() ([]byte, error)    { return nil, c.err }
func (c refusedFormatCommand) StdoutPipe() (io.ReadCloser, error) { return nil, c.err }
func (c refusedFormatCommand) StderrPipe() (io.ReadCloser, error) { return nil, c.err }
func (refusedFormatCommand) Stop()                                {}
func (refusedFormatCommand) SetDir(string)                        {}
func (refusedFormatCommand) SetEnv([]string)                      {}
func (refusedFormatCommand) SetStdin(io.Reader)                   {}
func (refusedFormatCommand) SetStdout(io.Writer)                  {}
func (refusedFormatCommand) SetStderr(io.Writer)                  {}
