package csi

import (
	"fmt"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	longhornclient "github.com/longhorn/longhorn-manager/client"
)

// fakeBackupVolumes is the backup volume API of a manager that authorizes its
// callers: it refuses a backup of another backup volume than the one an
// action is called on. backups maps a backup to the backup volume holding it.
type fakeBackupVolumes struct {
	longhornclient.BackupVolumeOperations

	backupVolumes []longhornclient.BackupVolume
	backups       map[string]string

	deleteCalls []string
}

func (f *fakeBackupVolumes) List(*longhornclient.ListOpts) (*longhornclient.BackupVolumeCollection, error) {
	return &longhornclient.BackupVolumeCollection{Data: f.backupVolumes}, nil
}

func (f *fakeBackupVolumes) refusal(bv *longhornclient.BackupVolume, backupName string) error {
	if holder, ok := f.backups[backupName]; ok && holder != bv.Name {
		return fmt.Errorf("403 Forbidden: backup %q is not a backup of backup volume %q", backupName, bv.Name)
	}
	return nil
}

func (f *fakeBackupVolumes) ActionBackupGet(bv *longhornclient.BackupVolume, input *longhornclient.BackupInput) (*longhornclient.Backup, error) {
	if err := f.refusal(bv, input.Name); err != nil {
		return nil, err
	}
	if _, ok := f.backups[input.Name]; !ok {
		return nil, fmt.Errorf("404 Not Found")
	}
	return &longhornclient.Backup{Name: input.Name, Url: "s3://bucket@region/?backup=" + input.Name + "&volume=" + bv.VolumeName}, nil
}

func (f *fakeBackupVolumes) ActionBackupDelete(bv *longhornclient.BackupVolume, input *longhornclient.BackupInput) (*longhornclient.BackupVolume, error) {
	f.deleteCalls = append(f.deleteCalls, bv.Name)
	if err := f.refusal(bv, input.Name); err != nil {
		return nil, err
	}
	delete(f.backups, input.Name)
	return bv, nil
}

func newBackupVolumeTestServer(backups map[string]string) (*ControllerServer, *fakeBackupVolumes) {
	api := &fakeBackupVolumes{
		backupVolumes: []longhornclient.BackupVolume{
			{Name: "bv-on-target-1", VolumeName: "vol-1"},
			{Name: "bv-on-target-2", VolumeName: "vol-1"},
			{Name: "bv-of-another-volume", VolumeName: "vol-2"},
		},
		backups: backups,
	}
	cs := &ControllerServer{
		apiClient: &longhornclient.RancherClient{BackupVolume: api},
		log:       logrus.NewEntry(logrus.New()),
	}
	return cs, api
}

// A volume has one backup volume per backup target. The backup of a CSI
// snapshot is on one of them, and the API refuses it on the others.
func TestCleanupBackupDeletesFromBackupVolumeThatHoldsBackup(t *testing.T) {
	testCases := []struct {
		name        string
		holder      string
		expectCalls []string
	}{
		{name: "on the first backup volume", holder: "bv-on-target-1", expectCalls: []string{"bv-on-target-1"}},
		{name: "on the second backup volume", holder: "bv-on-target-2", expectCalls: []string{"bv-on-target-1", "bv-on-target-2"}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cs, api := newBackupVolumeTestServer(map[string]string{"backup-1": tc.holder})

			require.NoError(t, cs.cleanupBackup("vol-1", "backup-1"))

			assert.NotContains(t, api.backups, "backup-1")
			assert.Equal(t, tc.expectCalls, api.deleteCalls)
		})
	}
}

// Deleting a CSI snapshot is repeated until it succeeds: a backup that is
// already gone is no error.
func TestCleanupBackupOfMissingBackupSucceeds(t *testing.T) {
	cs, api := newBackupVolumeTestServer(map[string]string{})

	require.NoError(t, cs.cleanupBackup("vol-1", "backup-1"))

	assert.Equal(t, []string{"bv-on-target-1"}, api.deleteCalls)
}

func TestCleanupBackupReportsBackupNoBackupVolumeAccepts(t *testing.T) {
	cs, api := newBackupVolumeTestServer(map[string]string{"backup-1": "bv-of-another-volume"})

	err := cs.cleanupBackup("vol-1", "backup-1")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "bv-on-target-2", "the error of the last backup volume is reported")
	assert.Contains(t, api.backups, "backup-1")
}

func TestGetBackupFromBackupVolumesFindsBackupOnAnyBackupTarget(t *testing.T) {
	for _, holder := range []string{"bv-on-target-1", "bv-on-target-2"} {
		t.Run(holder, func(t *testing.T) {
			cs, _ := newBackupVolumeTestServer(map[string]string{"backup-1": holder})
			bvs, err := cs.getBackupVolumes("vol-1")
			require.NoError(t, err)
			require.Len(t, bvs, 2)

			backup, err := cs.getBackupFromBackupVolumes(bvs, "backup-1")

			require.NoError(t, err)
			require.NotNil(t, backup)
			assert.Equal(t, "backup-1", backup.Name)
		})
	}
	t.Run("on no backup volume of the volume", func(t *testing.T) {
		cs, _ := newBackupVolumeTestServer(map[string]string{})
		bvs, err := cs.getBackupVolumes("vol-1")
		require.NoError(t, err)

		backup, err := cs.getBackupFromBackupVolumes(bvs, "backup-1")

		assert.Nil(t, backup)
		assert.Error(t, err)
	})
}
