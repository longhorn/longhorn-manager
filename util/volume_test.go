package util

import (
	"testing"

	"github.com/stretchr/testify/assert"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

func TestSharedBlockVolumeMarkedMigratableIsNotMigrated(t *testing.T) {
	// The webhook allows a migratable shared block volume, but it is attached
	// to multiple nodes without live migration.
	v := &longhorn.Volume{Spec: longhorn.VolumeSpec{
		AccessMode:  longhorn.AccessModeReadWriteMany,
		SharedBlock: true,
		Migratable:  true,
	}}
	assert.False(t, IsMigratableVolume(v))
	assert.True(t, IsSharedBlockVolume(v))
	assert.False(t, IsRegularRWXVolume(v))
}
