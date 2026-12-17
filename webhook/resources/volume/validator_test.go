package volume

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/kubernetes/fake"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
	werror "github.com/longhorn/longhorn-manager/webhook/error"
)

const tib = int64(1) << 40

func TestCheckECExpansionCeiling(t *testing.T) {
	testCases := []struct {
		name         string
		creationSize int64
		newSize      int64
		wantErr      bool
	}{
		{
			name:         "unknown creation size fails open",
			creationSize: 0,
			newSize:      100 * tib,
			wantErr:      false,
		},
		{
			name:         "exactly 10x is allowed",
			creationSize: tib,
			newSize:      10 * tib,
			wantErr:      false,
		},
		{
			name:         "one byte past 10x is rejected",
			creationSize: tib,
			newSize:      10*tib + 1,
			wantErr:      true,
		},
		{
			name:         "below ceiling is allowed",
			creationSize: tib,
			newSize:      2 * tib,
			wantErr:      false,
		},
		{
			name:         "growth past the creation cap is allowed within 10x",
			creationSize: 200 * tib,
			newSize:      2000 * tib, // > EcLvstoreMaxCreationSize; the cap is creation-only
			wantErr:      false,
		},
		{
			name:         "overflow guard rejects absurd creation size",
			creationSize: int64(^uint64(0) >> 1), // math.MaxInt64
			newSize:      tib,
			wantErr:      true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := checkECExpansionCeiling("test-vol", tc.creationSize, tc.newSize)
			if (err != nil) != tc.wantErr {
				t.Errorf("checkECExpansionCeiling(creationSize=%v, newSize=%v) error = %v, wantErr %v",
					tc.creationSize, tc.newSize, err, tc.wantErr)
			}
		})
	}
}

func TestECCreationSizeCap(t *testing.T) {
	// The cap comes from the vendored EcLvstoreMaxCreationSize: SPDK rejects
	// lvstore creation when the metadata page count exceeds UINT32_MAX, which
	// at the pinned ratio is (MaxUint32 / 10) * 4 MiB, roughly 1.6 PiB. Pin
	// its magnitude to catch a silently changed constant.
	maxCreationSize := int64(spdktypes.EcLvstoreMaxCreationSize)
	const pib = tib << 10
	if maxCreationSize <= pib || maxCreationSize >= 2*pib {
		t.Errorf("EcLvstoreMaxCreationSize = %v, expected within (1 PiB, 2 PiB)", maxCreationSize)
	}

	// The maximum volume size depends on the EC geometry because the cap is
	// checked against the EC bdev usable size, not the raw volume size.
	const k, stripSizeKB = 4, 64
	maxVolumeSize := spdktypes.MaxECVolumeSizeForCreation(k, stripSizeKB)
	if maxVolumeSize >= maxCreationSize {
		t.Errorf("MaxECVolumeSizeForCreation = %v, expected below EcLvstoreMaxCreationSize %v (metadata margin)", maxVolumeSize, maxCreationSize)
	}

	testCases := []struct {
		name       string
		layoutType longhorn.VolumeDataLayoutType
		size       int64
		wantErr    bool
	}{
		{
			name:       "sharded volume at the maximum is allowed",
			layoutType: longhorn.VolumeDataLayoutTypeSharded,
			size:       maxVolumeSize,
			wantErr:    false,
		},
		{
			name:       "sharded volume one byte over the maximum is rejected",
			layoutType: longhorn.VolumeDataLayoutTypeSharded,
			size:       maxVolumeSize + 1,
			wantErr:    true,
		},
		{
			name:       "non-sharded volume over the maximum is allowed",
			layoutType: longhorn.VolumeDataLayoutTypeReplicated,
			size:       maxVolumeSize + 1,
			wantErr:    false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			volume := &longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: "test-vol"},
				Spec: longhorn.VolumeSpec{
					Size: tc.size,
					DataLayout: longhorn.VolumeDataLayout{
						Type:        tc.layoutType,
						DataChunks:  k,
						StripSizeKB: stripSizeKB,
					},
				},
			}
			err := checkECCreationSizeCap(volume, tc.size)
			if (err != nil) != tc.wantErr {
				t.Errorf("checkECCreationSizeCap(type=%v, size=%v) error = %v, wantErr %v",
					tc.layoutType, tc.size, err, tc.wantErr)
			}
		})
	}
}

func TestValidateTopologyZonePin(t *testing.T) {
	newVolume := func(terms []longhorn.VolumeTopologyTerm, affinity longhorn.ReplicaZoneSoftAntiAffinity) *longhorn.Volume {
		return &longhorn.Volume{
			Spec: longhorn.VolumeSpec{
				TopologyRequirement:         terms,
				ReplicaZoneSoftAntiAffinity: affinity,
			},
		}
	}
	pinned := []longhorn.VolumeTopologyTerm{{Zone: "zone-1", Region: "region-1"}}

	assert.NoError(t, validateTopologyZonePin(newVolume(pinned, longhorn.ReplicaZoneSoftAntiAffinityEnabled)))

	err := validateTopologyZonePin(newVolume(pinned, longhorn.ReplicaZoneSoftAntiAffinityDisabled))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "zone anti-affinity cannot be satisfied within one zone")

	// The mutator fills enabled before validation, so ignored on a pinned
	// volume only occurs when something bypasses it; the invariant still
	// rejects it.
	assert.Error(t, validateTopologyZonePin(newVolume(pinned, longhorn.ReplicaZoneSoftAntiAffinityDefault)))

	// Volumes that do not pin a single zone are free to use any value.
	regionOnly := []longhorn.VolumeTopologyTerm{{Region: "region-1"}}
	assert.NoError(t, validateTopologyZonePin(newVolume(regionOnly, longhorn.ReplicaZoneSoftAntiAffinityDisabled)))
	assert.NoError(t, validateTopologyZonePin(newVolume(nil, longhorn.ReplicaZoneSoftAntiAffinityDisabled)))
}

func TestValidateVolumeAntiAffinity(t *testing.T) {
	newVolume := func(value longhorn.VolumeAntiAffinity, replicas int, fromPod *longhorn.InheritedVolumeAntiAffinity) *longhorn.Volume {
		return &longhorn.Volume{
			Spec: longhorn.VolumeSpec{
				NumberOfReplicas:            replicas,
				VolumeAntiAffinity:          value,
				InheritedVolumeAntiAffinity: fromPod,
			},
		}
	}
	fromPod := func(operator metav1.LabelSelectorOperator) *longhorn.InheritedVolumeAntiAffinity {
		return &longhorn.InheritedVolumeAntiAffinity{
			Pod: "prod/kafka-0",
			RequiredTerms: []longhorn.VolumeAntiAffinityTerm{{
				Namespaces: []string{"prod"},
				LabelSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: "app", Operator: operator, Values: []string{"kafka"}},
				}},
			}},
		}
	}

	assert.NoError(t, validateVolumeAntiAffinity(newVolume("", 3, nil)))
	assert.NoError(t, validateVolumeAntiAffinity(newVolume(longhorn.VolumeAntiAffinityDisabled, 3, nil)))
	assert.NoError(t, validateVolumeAntiAffinity(newVolume(longhorn.VolumeAntiAffinityEnabled, 1, fromPod(metav1.LabelSelectorOpIn))))

	err := validateVolumeAntiAffinity(newVolume(longhorn.VolumeAntiAffinityEnabled, 3, nil))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "replica count should be 1")

	assert.Error(t, validateVolumeAntiAffinity(newVolume("required", 1, nil)))
	assert.Error(t, validateVolumeAntiAffinity(newVolume(longhorn.VolumeAntiAffinityEnabled, 1, fromPod("Between"))))

	// A linked-clone replica has to stay on a node of the source volume.
	linkedClone := newVolume(longhorn.VolumeAntiAffinityEnabled, 1, nil)
	linkedClone.Spec.CloneMode = longhorn.CloneModeLinkedClone
	err = validateVolumeAntiAffinity(linkedClone)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not supported for linked-clone volumes")
	linkedClone.Spec.VolumeAntiAffinity = longhorn.VolumeAntiAffinityDisabled
	assert.NoError(t, validateVolumeAntiAffinity(linkedClone))

	// EC volumes place shards instead of replicas.
	ec := newVolume(longhorn.VolumeAntiAffinityEnabled, 1, nil)
	ec.Spec.DataLayout.Type = longhorn.VolumeDataLayoutTypeSharded
	ec.Spec.DataLocality = longhorn.DataLocalityDisabled
	err = validateShardedConstraints(ec)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "spec.volumeAntiAffinity is not supported")
	ec.Spec.VolumeAntiAffinity = longhorn.VolumeAntiAffinityDisabled
	assert.NoError(t, validateShardedConstraints(ec))
}

func TestValidateEndpointNetwork(t *testing.T) {
	testCases := []struct {
		name            string
		endpointNetwork string
		accessMode      longhorn.AccessMode
		migratable      bool
		expectedError   string
	}{
		{
			name:       "no endpoint network on an RWO volume",
			accessMode: longhorn.AccessModeReadWriteOnce,
		},
		{
			name:       "no endpoint network on a migratable volume",
			accessMode: longhorn.AccessModeReadWriteMany,
			migratable: true,
		},
		{
			name:            "endpoint network on a regular RWX volume",
			endpointNetwork: "kube-system/rwx-net-a",
			accessMode:      longhorn.AccessModeReadWriteMany,
		},
		{
			name:            "endpoint network without a namespace",
			endpointNetwork: "rwx-net",
			accessMode:      longhorn.AccessModeReadWriteMany,
			expectedError:   "<NAMESPACE>/<NETWORK-ATTACHMENT-DEFINITION>",
		},
		{
			name:            "endpoint network with an empty namespace",
			endpointNetwork: "/rwx-net-a",
			accessMode:      longhorn.AccessModeReadWriteMany,
			expectedError:   "invalid namespace",
		},
		{
			name:            "endpoint network with an invalid namespace",
			endpointNetwork: "Kube System/rwx-net-a",
			accessMode:      longhorn.AccessModeReadWriteMany,
			expectedError:   "invalid namespace",
		},
		{
			name:            "endpoint network with an empty name",
			endpointNetwork: "kube-system/",
			accessMode:      longhorn.AccessModeReadWriteMany,
			expectedError:   "invalid network attachment definition name",
		},
		{
			name:            "endpoint network with an invalid name",
			endpointNetwork: "kube-system/rwx net a",
			accessMode:      longhorn.AccessModeReadWriteMany,
			expectedError:   "invalid network attachment definition name",
		},
		{
			name:            "endpoint network on an RWO volume",
			endpointNetwork: "kube-system/rwx-net-a",
			accessMode:      longhorn.AccessModeReadWriteOnce,
			expectedError:   "only supported in ReadWriteMany",
		},
		{
			name:            "endpoint network on an RWOP volume",
			endpointNetwork: "kube-system/rwx-net-a",
			accessMode:      longhorn.AccessModeReadWriteOncePod,
			expectedError:   "only supported in ReadWriteMany",
		},
		{
			name:            "endpoint network on a migratable volume",
			endpointNetwork: "kube-system/rwx-net-a",
			accessMode:      longhorn.AccessModeReadWriteMany,
			migratable:      true,
			expectedError:   "not supported for migratable volumes",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateEndpointNetwork(&longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					EndpointNetwork: tc.endpointNetwork,
					AccessMode:      tc.accessMode,
					Migratable:      tc.migratable,
				},
			})
			if tc.expectedError == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.expectedError)
		})
	}
}

// newEndpointNetworkTestVolume returns an RWX volume that passes the checks in
// Update up to the endpoint network checks.
func newEndpointNetworkTestVolume(endpointNetwork string) *longhorn.Volume {
	return &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: "test-vol", Namespace: linkedCloneTestNamespace},
		Spec: longhorn.VolumeSpec{
			Size:                        1 << 30,
			NumberOfReplicas:            1,
			AccessMode:                  longhorn.AccessModeReadWriteMany,
			DataEngine:                  longhorn.DataEngineTypeV1,
			DataLocality:                longhorn.DataLocalityDisabled,
			ReplicaAutoBalance:          longhorn.ReplicaAutoBalanceIgnored,
			UnmapMarkSnapChainRemoved:   longhorn.UnmapMarkSnapChainRemovedIgnored,
			ReplicaSoftAntiAffinity:     longhorn.ReplicaSoftAntiAffinityDefault,
			ReplicaZoneSoftAntiAffinity: longhorn.ReplicaZoneSoftAntiAffinityDefault,
			ReplicaDiskSoftAntiAffinity: longhorn.ReplicaDiskSoftAntiAffinityDefault,
			OfflineRebuilding:           longhorn.VolumeOfflineRebuildingIgnored,
			EndpointNetwork:             endpointNetwork,
		},
	}
}

func TestUpdateRejectsEndpointNetworkChange(t *testing.T) {
	v := &volumeValidator{ds: newLinkedCloneTestDataStore(t, nil, nil)}
	oldVolume := newEndpointNetworkTestVolume("kube-system/rwx-net-a")

	// Update has later checks that this test does not set up. Without a change of
	// the endpoint network, none of its errors is about the endpoint network.
	if err := v.Update(nil, oldVolume, newEndpointNetworkTestVolume("kube-system/rwx-net-a")); err != nil {
		assert.NotContains(t, err.Error(), "endpointNetwork")
	}

	for name, endpointNetwork := range map[string]string{
		"changed": "kube-system/rwx-net-b",
		"cleared": "",
	} {
		t.Run(name, func(t *testing.T) {
			err := v.Update(nil, oldVolume, newEndpointNetworkTestVolume(endpointNetwork))
			require.Error(t, err)
			assert.Contains(t, err.Error(), ".spec.endpointNetwork")
		})
	}
}

func TestUpdateRechecksEndpointNetworkVolumeType(t *testing.T) {
	v := &volumeValidator{ds: newLinkedCloneTestDataStore(t, nil, nil)}

	t.Run("switched to RWO", func(t *testing.T) {
		newVolume := newEndpointNetworkTestVolume("kube-system/rwx-net-a")
		newVolume.Spec.AccessMode = longhorn.AccessModeReadWriteOnce
		err := v.Update(nil, newEndpointNetworkTestVolume("kube-system/rwx-net-a"), newVolume)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "only supported in ReadWriteMany")
	})

	t.Run("made migratable", func(t *testing.T) {
		newVolume := newEndpointNetworkTestVolume("kube-system/rwx-net-a")
		newVolume.Spec.Migratable = true
		err := v.Update(nil, newEndpointNetworkTestVolume("kube-system/rwx-net-a"), newVolume)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not supported for migratable volumes")
	})

	// The name is checked at creation only, so that an existing volume can still be
	// updated and deleted if the name rules change.
	t.Run("name that is rejected at creation", func(t *testing.T) {
		const name = "Kube System/rwx-net-a"
		require.Error(t, validateEndpointNetwork(newEndpointNetworkTestVolume(name)))
		if err := v.Update(nil, newEndpointNetworkTestVolume(name), newEndpointNetworkTestVolume(name)); err != nil {
			assert.NotContains(t, err.Error(), "endpointNetwork")
		}
	})
}

const linkedCloneTestNamespace = "longhorn-system"

// newLinkedCloneTestDataStore returns a datastore whose volume and snapshot
// listers serve the given objects, as if the informers had already delivered them.
func newLinkedCloneTestDataStore(t *testing.T, volumes []*longhorn.Volume, snapshots []*longhorn.Snapshot) *datastore.DataStore {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	informerFactories := util.NewInformerFactories(linkedCloneTestNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(linkedCloneTestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	for _, volume := range volumes {
		require.NoError(t, volumeIndexer.Add(volume))
	}
	snapshotIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Snapshots().Informer().GetIndexer()
	for _, snapshot := range snapshots {
		require.NoError(t, snapshotIndexer.Add(snapshot))
	}
	return ds
}

// TestValidateLinkedCloneSize checks the size a linked clone inherits from its
// source. Restores are skipped: their size comes from the backup, which the mutator
// has already applied, so there is no user input to validate.
func TestValidateLinkedCloneSize(t *testing.T) {
	const (
		srcVolName = "src-vol"
		snapName   = "snap-0"
		gib        = int64(1) << 30
	)

	testCases := []struct {
		name        string
		size        int64
		fromBackup  string
		dataSource  longhorn.VolumeDataSource
		restoreSize int64
		srcSpecSize int64
		wantErr     bool
	}{
		{
			name:        "size matching the source snapshot is accepted",
			size:        2 * gib,
			dataSource:  types.NewVolumeDataSourceTypeSnapshot(srcVolName, snapName),
			restoreSize: 2 * gib,
			srcSpecSize: 2 * gib,
		},
		{
			name:        "size not matching the source snapshot is rejected",
			size:        3 * gib,
			dataSource:  types.NewVolumeDataSourceTypeSnapshot(srcVolName, snapName),
			restoreSize: 2 * gib,
			srcSpecSize: 2 * gib,
			wantErr:     true,
		},
		{
			// The source volume spec.size must not stand in for the snapshot's, so an
			// expanded source cannot make a stale size look valid.
			name:        "unsynced RestoreSize is rejected",
			size:        3 * gib,
			dataSource:  types.NewVolumeDataSourceTypeSnapshot(srcVolName, snapName),
			restoreSize: 0,
			srcSpecSize: 3 * gib,
			wantErr:     true,
		},
		{
			name:        "without a snapshot the source volume size is used",
			size:        2 * gib,
			dataSource:  types.NewVolumeDataSourceTypeVolume(srcVolName),
			srcSpecSize: 2 * gib,
		},
		{
			// Larger than the source: the clone may have been expanded before backup.
			name:        "restore is not checked against the source",
			size:        3 * gib,
			fromBackup:  "s3://backupbucket@us-east-1/?backup=backup-1&volume=clone-vol",
			dataSource:  types.NewVolumeDataSourceTypeSnapshot(srcVolName, snapName),
			restoreSize: 2 * gib,
			srcSpecSize: 2 * gib,
		},
		{
			// Syncing RestoreSize needs a running engine, so a detached source must not
			// block a restore that does not depend on its size.
			name:        "restore with unsynced RestoreSize is accepted",
			size:        3 * gib,
			fromBackup:  "s3://backupbucket@us-east-1/?backup=backup-1&volume=clone-vol",
			dataSource:  types.NewVolumeDataSourceTypeSnapshot(srcVolName, snapName),
			restoreSize: 0,
			srcSpecSize: 2 * gib,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srcVol := &longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: srcVolName, Namespace: linkedCloneTestNamespace},
				Spec:       longhorn.VolumeSpec{Size: tc.srcSpecSize},
			}
			snap := &longhorn.Snapshot{
				ObjectMeta: metav1.ObjectMeta{Name: snapName, Namespace: linkedCloneTestNamespace},
				Spec:       longhorn.SnapshotSpec{Volume: srcVolName},
				Status:     longhorn.SnapshotStatus{RestoreSize: tc.restoreSize},
			}
			v := &volumeValidator{ds: newLinkedCloneTestDataStore(t,
				[]*longhorn.Volume{srcVol}, []*longhorn.Snapshot{snap})}

			err := v.validateLinkedCloneSize(&longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: "clone-vol", Namespace: linkedCloneTestNamespace},
				Spec: longhorn.VolumeSpec{
					Size:       tc.size,
					FromBackup: tc.fromBackup,
					DataSource: tc.dataSource,
					CloneMode:  longhorn.CloneModeLinkedClone,
				},
			})
			if tc.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestVerifyVolumeDataSourceEncryption(t *testing.T) {
	const (
		srcVolName  = "src-vol"
		destVolName = "dest-vol"
		snapName    = "snap-0"
	)

	testCases := []struct {
		name          string
		dataSource    longhorn.VolumeDataSource
		srcEncrypted  bool
		destEncrypted bool
		wantErr       bool
	}{
		{
			name:          "plain to plain is allowed",
			dataSource:    types.NewVolumeDataSourceTypeVolume(srcVolName),
			srcEncrypted:  false,
			destEncrypted: false,
			wantErr:       false,
		},
		{
			name:          "encrypted to encrypted is allowed",
			dataSource:    types.NewVolumeDataSourceTypeVolume(srcVolName),
			srcEncrypted:  true,
			destEncrypted: true,
			wantErr:       false,
		},
		{
			name:          "plain to encrypted is rejected",
			dataSource:    types.NewVolumeDataSourceTypeVolume(srcVolName),
			srcEncrypted:  false,
			destEncrypted: true,
			wantErr:       true,
		},
		{
			name:          "encrypted to plain is rejected",
			dataSource:    types.NewVolumeDataSourceTypeVolume(srcVolName),
			srcEncrypted:  true,
			destEncrypted: false,
			wantErr:       true,
		},
		{
			name:          "snapshot source with matching encryption is allowed",
			dataSource:    types.NewVolumeDataSourceTypeSnapshot(srcVolName, snapName),
			srcEncrypted:  true,
			destEncrypted: true,
			wantErr:       false,
		},
		{
			name:          "snapshot source plain to encrypted is rejected",
			dataSource:    types.NewVolumeDataSourceTypeSnapshot(srcVolName, snapName),
			srcEncrypted:  false,
			destEncrypted: true,
			wantErr:       true,
		},
		{
			name:          "snapshot source encrypted to plain is rejected",
			dataSource:    types.NewVolumeDataSourceTypeSnapshot(srcVolName, snapName),
			srcEncrypted:  true,
			destEncrypted: false,
			wantErr:       true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			srcVol := &longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: srcVolName, Namespace: linkedCloneTestNamespace},
				Spec: longhorn.VolumeSpec{
					Encrypted:  tc.srcEncrypted,
					DataEngine: longhorn.DataEngineTypeV1,
				},
			}
			destVol := &longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: destVolName, Namespace: linkedCloneTestNamespace},
				Spec: longhorn.VolumeSpec{
					DataSource: tc.dataSource,
					Encrypted:  tc.destEncrypted,
					DataEngine: longhorn.DataEngineTypeV1,
				},
			}
			ds := newLinkedCloneTestDataStore(t, []*longhorn.Volume{srcVol}, nil)

			err := verifyVolumeDataSource(ds, destVol)
			if !tc.wantErr {
				assert.NoError(t, err)
				return
			}
			var admitErr werror.AdmitError
			require.ErrorAs(t, err, &admitErr)
			status := admitErr.AsResult()
			assert.Equal(t, metav1.StatusReasonInvalid, status.Reason)
			require.NotNil(t, status.Details)
			require.Len(t, status.Details.Causes, 1)
			assert.Equal(t, "spec.encrypted", status.Details.Causes[0].Field)
		})
	}
}

func TestValidateExpansionSizeV2EncryptedHeader(t *testing.T) {
	const mib = int64(1) << 20
	newVolume := func(dataEngine longhorn.DataEngineType, encrypted bool, luksHeaderLabel string, size int64) *longhorn.Volume {
		v := &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{Name: "test-vol", Namespace: linkedCloneTestNamespace},
			Spec: longhorn.VolumeSpec{
				DataEngine: dataEngine,
				Encrypted:  encrypted,
				Size:       size,
			},
		}
		if luksHeaderLabel != "" {
			v.Labels = map[string]string{types.LonghornLabelV2EncryptedVolumeWithLuksHeader: luksHeaderLabel}
		}
		return v
	}

	testCases := []struct {
		name       string
		dataEngine longhorn.DataEngineType
		encrypted  bool
		label      string
		newSize    int64
		wantReject bool
	}{
		{"v2 encrypted grows by less than the header", longhorn.DataEngineTypeV2, true, longhorn.TrueValue, 1026 * mib, true},
		{"v2 encrypted grows by the header size", longhorn.DataEngineTypeV2, true, longhorn.TrueValue, 1040 * mib, true},
		{"v2 encrypted grows by more than the header", longhorn.DataEngineTypeV2, true, longhorn.TrueValue, 1041 * mib, false},
		{"v2 encrypted without the header label", longhorn.DataEngineTypeV2, true, "", 1026 * mib, false},
		{"v2 not encrypted", longhorn.DataEngineTypeV2, false, "", 1026 * mib, false},
		{"v1 encrypted", longhorn.DataEngineTypeV1, true, longhorn.TrueValue, 1026 * mib, false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			v := &volumeValidator{ds: newLinkedCloneTestDataStore(t, nil, nil)}
			oldVolume := newVolume(tc.dataEngine, tc.encrypted, tc.label, 1024*mib)
			err := v.validateExpansionSize(oldVolume, newVolume(tc.dataEngine, tc.encrypted, tc.label, tc.newSize))
			// Allowed cases fail later on the volume readiness check, which this test does not set up.
			rejected := err != nil && strings.Contains(err.Error(), "LUKS2 header size")
			assert.Equal(t, tc.wantReject, rejected, "err: %v", err)
		})
	}
}

// TestValidateRestoreEncryption checks that a backup of an encrypted volume cannot be
// restored to an unencrypted volume. The backup contains the LUKS2 header, so such a
// restore would never complete and the volume would be stuck attached.
func TestValidateRestoreEncryption(t *testing.T) {
	encryptedBackup := &longhorn.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: mutatorTestBackupName, Namespace: mutatorTestNamespace},
		Status: longhorn.BackupStatus{
			Labels: map[string]string{types.LonghornLabelVolumeEncrypted: types.LonghornLabelValueEnabled},
		},
	}
	unencryptedBackup := &longhorn.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: mutatorTestBackupName, Namespace: mutatorTestNamespace},
	}

	testCases := []struct {
		name       string
		backups    []*longhorn.Backup
		fromBackup string
		encrypted  bool
		wantErr    bool
	}{
		{
			name: "volume not restored from a backup is accepted",
		},
		{
			name:       "encrypted backup restored to an unencrypted volume is rejected",
			backups:    []*longhorn.Backup{encryptedBackup},
			fromBackup: mutatorTestBackupURL,
			wantErr:    true,
		},
		{
			name:       "encrypted backup restored to an encrypted volume is accepted",
			backups:    []*longhorn.Backup{encryptedBackup},
			fromBackup: mutatorTestBackupURL,
			encrypted:  true,
		},
		{
			name:       "unencrypted backup restored to an unencrypted volume is accepted",
			backups:    []*longhorn.Backup{unencryptedBackup},
			fromBackup: mutatorTestBackupURL,
		},
		{
			name:       "missing backup is rejected",
			fromBackup: mutatorTestBackupURL,
			wantErr:    true,
		},
		{
			name:       "invalid backup URL is rejected",
			fromBackup: "invalid-url",
			wantErr:    true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			v := &volumeValidator{ds: newMutatorTestDataStore(t, tc.backups...)}
			err := v.validateRestoreEncryption(&longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: "restored-vol", Namespace: mutatorTestNamespace},
				Spec: longhorn.VolumeSpec{
					FromBackup: tc.fromBackup,
					Encrypted:  tc.encrypted,
				},
			})
			if tc.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestValidateLocalVolume(t *testing.T) {
	base := func() *longhorn.Volume {
		return &longhorn.Volume{
			Spec: longhorn.VolumeSpec{
				DataEngine:       longhorn.DataEngineTypeLocal,
				NumberOfReplicas: 1,
				DataLocality:     longhorn.DataLocalityStrictLocal,
				AccessMode:       longhorn.AccessModeReadWriteOnce,
			},
		}
	}

	testCases := []struct {
		name    string
		mutate  func(*longhorn.Volume)
		wantErr bool
	}{
		{name: "valid local volume", mutate: func(v *longhorn.Volume) {}},
		{name: "non-local volume is ignored", mutate: func(v *longhorn.Volume) {
			v.Spec.DataEngine = longhorn.DataEngineTypeV1
			v.Spec.NumberOfReplicas = 3
			v.Spec.DataLocality = longhorn.DataLocalityDisabled
		}},
		{name: "multiple replicas", mutate: func(v *longhorn.Volume) { v.Spec.NumberOfReplicas = 2 }, wantErr: true},
		{name: "wrong data locality", mutate: func(v *longhorn.Volume) { v.Spec.DataLocality = longhorn.DataLocalityBestEffort }, wantErr: true},
		{name: "rwx", mutate: func(v *longhorn.Volume) { v.Spec.AccessMode = longhorn.AccessModeReadWriteMany }, wantErr: true},
		{name: "migratable", mutate: func(v *longhorn.Volume) { v.Spec.Migratable = true }, wantErr: true},
		{name: "encrypted", mutate: func(v *longhorn.Volume) { v.Spec.Encrypted = true }, wantErr: true},
		{name: "backing image", mutate: func(v *longhorn.Volume) { v.Spec.BackingImage = "bi" }, wantErr: true},
		{name: "from backup", mutate: func(v *longhorn.Volume) { v.Spec.FromBackup = "s3://backup" }, wantErr: true},
		{name: "non-local volume may record thin", mutate: func(v *longhorn.Volume) {
			v.Spec.DataEngine = longhorn.DataEngineTypeV1
			v.Spec.NumberOfReplicas = 3
			v.Spec.DataLocality = longhorn.DataLocalityDisabled
			v.Spec.ProvisioningMode = longhorn.ProvisioningModeThin
		}},
		{name: "non-local volume cannot be thick", mutate: func(v *longhorn.Volume) {
			v.Spec.DataEngine = longhorn.DataEngineTypeV2
			v.Spec.NumberOfReplicas = 3
			v.Spec.DataLocality = longhorn.DataLocalityDisabled
			v.Spec.ProvisioningMode = longhorn.ProvisioningModeThick
		}, wantErr: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			v := base()
			tc.mutate(v)
			err := validateLocalVolume(v)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateLocalVolume() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestValidateVolumeNameWithoutReplicaName(t *testing.T) {
	testCases := map[string]struct {
		name       string
		dataEngine longhorn.DataEngineType
		wantErr    bool
	}{
		"v2 dynamically provisioned":         {"pvc-0b7c5c0e-4a43-4c41-9b0b-3f0f7f9d3a11", longhorn.DataEngineTypeV2, false},
		"v2 plain name":                      {"vol", longhorn.DataEngineTypeV2, false},
		"v2 engine-like name":                {"vol-e-0", longhorn.DataEngineTypeV2, false},
		"v2 non-hexadecimal ID":              {"vol-r-database", longhorn.DataEngineTypeV2, false},
		"v2 longer ID":                       {"vol-r-111111112", longhorn.DataEngineTypeV2, false},
		"v2 replica name":                    {"vol-r-1a2b3c4d", longhorn.DataEngineTypeV2, true},
		"v2 replica name with a suffix":      {"vol-r-1a2b3c4d-copy", longhorn.DataEngineTypeV2, true},
		"v2 replica name with a snap suffix": {"vol-r-1a2b3c4d-snap-foo", longhorn.DataEngineTypeV2, true},
		"v2 generated replica name":          {types.GenerateReplicaNameForVolume("vol"), longhorn.DataEngineTypeV2, true},
		"v1 replica name with a suffix":      {"vol-r-1a2b3c4d-copy", longhorn.DataEngineTypeV1, false},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			volume := &longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: tc.name},
				Spec:       longhorn.VolumeSpec{DataEngine: tc.dataEngine},
			}
			err := validateVolumeNameWithoutReplicaName(volume)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateVolumeNameWithoutReplicaName(%q) error = %v, wantErr %v", tc.name, err, tc.wantErr)
			}
		})
	}
}

// The name is checked at creation only, so that an existing volume with such a name can still be updated.
func TestReplicaNameInVolumeNameIsRejectedAtCreationOnly(t *testing.T) {
	v := &volumeValidator{ds: newLinkedCloneTestDataStore(t, nil, nil)}
	volume := newEndpointNetworkTestVolume("")
	volume.Name = "vol-r-1a2b3c4d-copy"
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Spec.UnmapMarkSnapChainRemoved = longhorn.UnmapMarkSnapChainRemovedDisabled
	volume.Spec.BackupBlockSize = types.BackupBlockSize2Mi
	volume.Spec.SnapshotMaxCount = types.MaxSnapshotNum
	volume.Spec.BackupTargetName = types.DefaultBackupTargetName

	err := v.Create(nil, volume)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot contain a replica name")

	require.NoError(t, v.Update(nil, volume, volume.DeepCopy()))
}

// TestValidateEncryptedVolMigrationEngineImage covers the CLI API version check that starts a migration of an encrypted volume.
// The check is about the engine image of a V1 volume. A V2 volume has no engine image, so it must not be rejected for it,
// with or without the label of the extended LUKS2 header (longhorn/longhorn#14812).
// The datastore is nil: a V2 volume must return before it reads anything.
func TestValidateEncryptedVolMigrationEngineImage(t *testing.T) {
	vol := func(dataEngine longhorn.DataEngineType, encrypted bool, migrationNodeID string) *longhorn.Volume {
		return &longhorn.Volume{
			Spec: longhorn.VolumeSpec{
				DataEngine:      dataEngine,
				Encrypted:       encrypted,
				MigrationNodeID: migrationNodeID,
			},
		}
	}
	withLuksLabel := func(v *longhorn.Volume) *longhorn.Volume {
		v.Labels = map[string]string{types.LonghornLabelV2EncryptedVolumeWithLuksHeader: longhorn.TrueValue}
		return v
	}

	testCases := []struct {
		name     string
		oldVol   *longhorn.Volume
		newVol   *longhorn.Volume
		errMatch string
	}{
		{
			name:   "v2 encrypted volume can start a migration",
			oldVol: withLuksLabel(vol(longhorn.DataEngineTypeV2, true, "")),
			newVol: withLuksLabel(vol(longhorn.DataEngineTypeV2, true, "node-2")),
		},
		{
			name:   "v2 encrypted volume created before the luks header label can start a migration",
			oldVol: vol(longhorn.DataEngineTypeV2, true, ""),
			newVol: vol(longhorn.DataEngineTypeV2, true, "node-2"),
		},
		{
			name:     "v1 encrypted volume without an engine image is still checked",
			oldVol:   vol(longhorn.DataEngineTypeV1, true, ""),
			newVol:   vol(longhorn.DataEngineTypeV1, true, "node-2"),
			errMatch: "empty image name",
		},
		{
			name:     "volume with an unset data engine is v1 and still checked",
			oldVol:   vol("", true, ""),
			newVol:   vol("", true, "node-2"),
			errMatch: "empty image name",
		},
		{
			name:   "v1 volume that is not encrypted is not checked",
			oldVol: vol(longhorn.DataEngineTypeV1, false, ""),
			newVol: vol(longhorn.DataEngineTypeV1, false, "node-2"),
		},
		{
			name:   "v1 encrypted volume that is already migrating is not checked again",
			oldVol: vol(longhorn.DataEngineTypeV1, true, "node-2"),
			newVol: vol(longhorn.DataEngineTypeV1, true, "node-2"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			v := &volumeValidator{}
			err := v.validateEncryptedVolMigrationEngineImage(tc.oldVol, tc.newVol)
			if tc.errMatch == "" {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.errMatch)
		})
	}
}

func TestValidateEngineNodeUpdate(t *testing.T) {
	const (
		compute = "compute"
		storage = "storage"
		// labeled nodes still run a full instance manager.
		labeled = "labeled"
		// switching nodes still run spdk_tgt, until their pod is recreated.
		switching = "switching"
	)
	volume := func(dataEngine longhorn.DataEngineType, nodeID, engineNodeID string) *longhorn.Volume {
		return &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{Name: "vol"},
			Spec:       longhorn.VolumeSpec{DataEngine: dataEngine, NodeID: nodeID, EngineNodeID: engineNodeID},
		}
	}
	v2 := longhorn.DataEngineTypeV2
	testCases := []struct {
		name        string
		old, new    *longhorn.Volume
		expectError bool
	}{
		{name: "attach to an initiator-only node with the engine on a storage node", old: volume(v2, "", ""), new: volume(v2, compute, storage)},
		{name: "attach to an initiator-only node with the engine on it", old: volume(v2, "", ""), new: volume(v2, compute, ""), expectError: true},
		{name: "move the engine to an initiator-only node", old: volume(v2, compute, storage), new: volume(v2, compute, compute), expectError: true},
		{name: "clear the engine node while attached to an initiator-only node", old: volume(v2, compute, storage), new: volume(v2, compute, ""), expectError: true},
		{name: "move the engine to another storage node", old: volume(v2, compute, storage), new: volume(v2, compute, "storage-2")},
		{name: "live upgrade moves the engine back to a labeled node with a full instance manager", old: volume(v2, labeled, storage), new: volume(v2, labeled, labeled)},
		{name: "migration completes on a node labeled during the migration", old: volume(v2, storage, ""), new: volume(v2, labeled, "")},
		{name: "move the engine to a node switching to initiator-only mode", old: volume(v2, compute, storage), new: volume(v2, compute, switching), expectError: true},
		{name: "detach keeps the engine node", old: volume(v2, compute, compute), new: volume(v2, "", compute)},
		{name: "unchanged engine node", old: volume(v2, compute, ""), new: volume(v2, compute, "")},
		{name: "v1 volume", old: volume(longhorn.DataEngineTypeV1, "", ""), new: volume(longhorn.DataEngineTypeV1, compute, "")},
		{name: "engine node without an instance manager", old: volume(v2, "", ""), new: volume(v2, "missing", "")},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
			lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
			informerFactories := util.NewInformerFactories(linkedCloneTestNamespace, kubeClient, lhClient, 0)
			ds := datastore.NewDataStoreForGlobal(linkedCloneTestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
			nodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
			initiatorOnlyLabel := map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}
			for _, nodeID := range []string{compute, labeled, switching} {
				require.NoError(t, nodeIndexer.Add(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeID, Labels: initiatorOnlyLabel}}))
			}
			imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
			for nodeID, mode := range map[string]struct{ spec, status bool }{
				compute: {true, true}, storage: {}, "storage-2": {}, labeled: {}, switching: {spec: true},
			} {
				im := &longhorn.InstanceManager{
					ObjectMeta: metav1.ObjectMeta{Name: "im-" + nodeID, Namespace: linkedCloneTestNamespace,
						Labels: types.GetInstanceManagerLabels(nodeID, "im-image", longhorn.InstanceManagerTypeAllInOne, v2)},
					Spec: longhorn.InstanceManagerSpec{NodeID: nodeID, Type: longhorn.InstanceManagerTypeAllInOne, DataEngine: v2},
				}
				im.Spec.DataEngineSpec.V2.InitiatorOnly = mode.spec
				im.Status.DataEngineStatus.V2.InitiatorOnly = mode.status
				require.NoError(t, imIndexer.Add(im))
			}

			err := (&volumeValidator{ds: ds}).validateEngineNodeUpdate(tc.old, tc.new)
			if tc.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "initiator-only")
				return
			}
			require.NoError(t, err)
		})
	}
}
