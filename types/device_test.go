package types

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	. "gopkg.in/check.v1"
)

func (s *TestSuite) TestGetDevicePathOf(c *C) {
	const mounts = `/dev/root / ext4 rw 0 0
/dev/sda1 /mnt/data ext4 rw 0 0
/dev/nvme0n1p1 /mnt/data/nested xfs rw 0 0
/dev/md0 /mnt/raid ext4 rw 0 0
/dev/mapper/vg-data /mnt/lvm xfs rw 0 0
`
	tests := []struct {
		name       string
		path       string
		mounts     string
		devicePath string
	}{
		{
			name:       "exact mount point",
			path:       "/mnt/data",
			mounts:     mounts,
			devicePath: "/dev/sda1",
		},
		{
			name:       "subdirectory",
			path:       "/mnt/data/longhorn",
			mounts:     mounts,
			devicePath: "/dev/sda1",
		},
		{
			name:       "trailing slash",
			path:       "/mnt/data/longhorn/",
			mounts:     mounts,
			devicePath: "/dev/sda1",
		},
		{
			name:       "nested mount",
			path:       "/mnt/data/nested/longhorn",
			mounts:     mounts,
			devicePath: "/dev/nvme0n1p1",
		},
		{
			name:       "nested mount listed first",
			path:       "/mnt/data/nested/longhorn",
			mounts:     "/dev/nvme0n1p1 /mnt/data/nested xfs rw 0 0\n/dev/sda1 /mnt/data ext4 rw 0 0\n/dev/root / ext4 rw 0 0\n",
			devicePath: "/dev/nvme0n1p1",
		},
		{
			name:       "directory boundary",
			path:       "/mnt/database/longhorn",
			mounts:     mounts,
			devicePath: "/dev/root",
		},
		{
			name:       "nested directory boundary",
			path:       "/mnt/data/nested-other/longhorn",
			mounts:     mounts,
			devicePath: "/dev/sda1",
		},
		{
			name:       "root mount",
			path:       "/",
			mounts:     mounts,
			devicePath: "/dev/root",
		},
		{
			name:       "directory on root filesystem",
			path:       "/var/lib/longhorn",
			mounts:     mounts,
			devicePath: "/dev/root",
		},
		{
			name:       "raid mount",
			path:       "/mnt/raid",
			mounts:     mounts,
			devicePath: "/dev/md0",
		},
		{
			name:       "raid subdirectory",
			path:       "/mnt/raid/longhorn",
			mounts:     mounts,
			devicePath: "/dev/md0",
		},
		{
			name:       "logical volume mount",
			path:       "/mnt/lvm",
			mounts:     mounts,
			devicePath: "/dev/mapper/vg-data",
		},
		{
			name:       "logical volume subdirectory",
			path:       "/mnt/lvm/longhorn",
			mounts:     mounts,
			devicePath: "/dev/mapper/vg-data",
		},
		{
			name:       "clean path",
			path:       "/mnt/data/../raid/longhorn",
			mounts:     mounts,
			devicePath: "/dev/md0",
		},
		{
			name:       "escaped space",
			path:       "/mnt/my data/longhorn",
			mounts:     `/dev/sda1 /mnt/my\040data ext4 rw 0 0`,
			devicePath: "/dev/sda1",
		},
		{
			name:       "escaped tab",
			path:       "/mnt/my\tdata/longhorn",
			mounts:     `/dev/sda1 /mnt/my\011data ext4 rw 0 0`,
			devicePath: "/dev/sda1",
		},
		{
			name:       "non-ASCII whitespace in mount path",
			path:       "/mnt/my\u00a0data/longhorn",
			mounts:     "/dev/sda1 /mnt/my\u00a0data ext4 rw 0 0",
			devicePath: "/dev/sda1",
		},
		{
			name:       "escaped newline",
			path:       "/mnt/my\ndata/longhorn",
			mounts:     `/dev/sda1 /mnt/my\012data ext4 rw 0 0`,
			devicePath: "/dev/sda1",
		},
		{
			name:       "escaped device and mount path",
			path:       `/mnt/my\040data/longhorn`,
			mounts:     `/dev/mapper/vg\134040 /mnt/my\134040data ext4 rw 0 0`,
			devicePath: `/dev/mapper/vg\040`,
		},
		{
			name:       "skip blank and short lines",
			path:       "/mnt/data/longhorn",
			mounts:     "\ninvalid\n/dev/sda1 /mnt/data ext4 rw 0 0\n",
			devicePath: "/dev/sda1",
		},
	}
	procMountPath := filepath.Join(c.MkDir(), "mounts")
	for _, tc := range tests {
		c.Assert(os.WriteFile(procMountPath, []byte(tc.mounts), 0600), IsNil)
		devicePath, err := getDevicePathOf(tc.path, procMountPath)
		c.Check(err, IsNil, Commentf("%s", tc.name))
		c.Check(devicePath, Equals, tc.devicePath, Commentf("%s", tc.name))
	}
}

func (s *TestSuite) TestGetDevicePathOfNotFound(c *C) {
	for _, mounts := range []string{"", "\ninvalid\n", "/dev/sda1 /mnt/data ext4 rw 0 0\n"} {
		procMountPath := filepath.Join(c.MkDir(), "mounts")
		c.Assert(os.WriteFile(procMountPath, []byte(mounts), 0600), IsNil)
		devicePath, err := getDevicePathOf("/mnt/database/longhorn", procMountPath)
		c.Assert(devicePath, Equals, "")
		c.Assert(err, ErrorMatches, "cannot find device path of /mnt/database/longhorn")
		c.Assert(ErrorIsNotFound(err), Equals, true)
	}
}

func (s *TestSuite) TestGetDevicePathOfMissingMountFile(c *C) {
	devicePath, err := getDevicePathOf("/mnt/data/longhorn", filepath.Join(c.MkDir(), "missing"))
	c.Assert(devicePath, Equals, "")
	c.Assert(errors.Is(err, os.ErrNotExist), Equals, true)
}

func (s *TestSuite) TestGetDevicePathOfReadError(c *C) {
	devicePath, err := getDevicePathOf("/mnt/data", c.MkDir())
	c.Assert(devicePath, Equals, "")
	c.Assert(err, ErrorMatches, "failed to read mount file .*: .*directory.*")
}

func (s *TestSuite) TestGetDevicePathOfLongMountEntry(c *C) {
	procMountPath := filepath.Join(c.MkDir(), "mounts")
	mounts := "overlay / overlay rw,lowerdir=" + strings.Repeat("x", 64*1024) + " 0 0\n/dev/sda1 /mnt/data ext4 rw 0 0\n"
	c.Assert(os.WriteFile(procMountPath, []byte(mounts), 0600), IsNil)
	devicePath, err := getDevicePathOf("/mnt/data/longhorn", procMountPath)
	c.Assert(err, IsNil)
	c.Assert(devicePath, Equals, "/dev/sda1")
}
