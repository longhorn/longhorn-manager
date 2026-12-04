package csi

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"k8s.io/mount-utils"

	utilexec "k8s.io/utils/exec"
)

type stagingTestExec struct {
	utilexec.Interface
	commands []string
	format   string
}

type stagingTestCmd struct {
	utilexec.Cmd
	output []byte
	err    error
}

func (c stagingTestCmd) CombinedOutput() ([]byte, error) { return c.output, c.err }

func (e *stagingTestExec) Command(name string, args ...string) utilexec.Cmd {
	e.commands = append(e.commands, name)
	switch name {
	case "blkid":
		if e.format == "" {
			return stagingTestCmd{err: utilexec.CodeExitError{Err: errors.New("no signature"), Code: 2}}
		}
		return stagingTestCmd{output: []byte("TYPE=" + e.format + "\n")}
	case "fsck", "mkfs.xfs":
		return stagingTestCmd{}
	default:
		panic("unexpected staging command: " + name)
	}
}

func TestStageMountPreservesObservedFilesystem(t *testing.T) {
	for _, tc := range []struct {
		name, first, second string
		wantCode            codes.Code
		wantCommands        []string
	}{
		{"XFS disappears before mount", "xfs", "", codes.Aborted, []string{"blkid"}},
		{"XFS is still present", "xfs", "xfs", codes.OK, []string{"blkid", "fsck"}},
		{"new filesystem", "", "", codes.OK, []string{"blkid", "mkfs.xfs"}},
		{"XFS appears before mount", "", "xfs", codes.OK, []string{"blkid", "fsck"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			device := filepath.Join(dir, "device")
			if err := os.WriteFile(device, nil, 0600); err != nil {
				t.Fatal(err)
			}
			exec := &stagingTestExec{format: tc.second}
			fakeMount := mount.NewFakeMounter(nil)
			mounter := mount.NewSafeFormatAndMount(fakeMount, exec)
			ns := &NodeServer{log: logrus.NewEntry(logrus.New())}
			err := ns.nodeStageMountVolume("vol", device, filepath.Join(dir, "stage"), "xfs", tc.first, nil, mounter)
			if status.Code(err) != tc.wantCode {
				t.Fatalf("got %v, want %v", err, tc.wantCode)
			}
			if !slices.Equal(exec.commands, tc.wantCommands) {
				t.Errorf("commands %v, want %v", exec.commands, tc.wantCommands)
			}
			if mounted := len(fakeMount.GetLog()) != 0; mounted != (tc.wantCode == codes.OK) {
				t.Errorf("mounted = %v", mounted)
			}
		})
	}
}
