package datastore

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	lhns "github.com/longhorn/go-common-libs/ns"

	"github.com/longhorn/longhorn-manager/hookexecutor/snapshothook"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
	lhinformerfactory "github.com/longhorn/longhorn-manager/k8s/pkg/client/informers/externalversions"
)

func TestCreateReplica(t *testing.T) {
	const (
		testNamespace   = "longhorn-system"
		testVolumeName  = "test-volume"
		testNodeID      = "test-node"
		testDiskID      = "test-disk"
		testReplicaName = "test-replica"
	)

	newTestDataStore := func(objects []runtime.Object) *DataStore {
		lhClient := lhfake.NewSimpleClientset(objects...) // nolint: staticcheck
		informerFactory := lhinformerfactory.NewSharedInformerFactory(lhClient, 0)

		replicaInformer := informerFactory.Longhorn().V1beta2().Replicas()

		ds := &DataStore{
			namespace:       testNamespace,
			lhClient:        lhClient,
			replicaLister:   replicaInformer.Lister(),
			ReplicaInformer: replicaInformer.Informer(),
		}

		return ds
	}

	startInformers := func(ds *DataStore, stopCh chan struct{}) error {
		go ds.ReplicaInformer.Run(stopCh)

		if !cache.WaitForCacheSync(stopCh, ds.ReplicaInformer.HasSynced) {
			return fmt.Errorf("failed to sync informer cache")
		}

		return nil
	}

	type testCase struct {
		name string

		existingObjects []runtime.Object
		startInformers  bool

		replica *longhorn.Replica

		expectError      bool
		expectedErrorMsg string
		validateResult   func(t *testing.T, ds *DataStore, created *longhorn.Replica, err error)
	}

	tests := map[string]testCase{
		"success-create replica with all fields": {
			name:            "success - create replica with all fields",
			existingObjects: []runtime.Object{},
			startInformers:  true,
			replica: &longhorn.Replica{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testReplicaName,
					Namespace: testNamespace,
				},
				Spec: longhorn.ReplicaSpec{
					InstanceSpec: longhorn.InstanceSpec{
						VolumeName: testVolumeName,
						NodeID:     testNodeID,
					},
					DiskID: testDiskID,
				},
			},
			expectError: false,
			validateResult: func(t *testing.T, ds *DataStore, created *longhorn.Replica, err error) {
				require.NoError(t, err)
				assert.NotNil(t, created)
				assert.Equal(t, testReplicaName, created.Name)
				assert.Equal(t, testVolumeName, created.Spec.VolumeName)
				assert.Equal(t, testNodeID, created.Spec.NodeID)
				assert.Equal(t, testDiskID, created.Spec.DiskID)

				// Verify replica exists in the client
				fetchedReplica, fetchErr := ds.lhClient.LonghornV1beta2().Replicas(testNamespace).Get(context.TODO(), testReplicaName, metav1.GetOptions{})
				require.NoError(t, fetchErr)
				assert.Equal(t, testReplicaName, fetchedReplica.Name)
			},
		},
		"failure-replica already exists": {
			name: "failure - replica already exists",
			existingObjects: []runtime.Object{
				&longhorn.Replica{
					ObjectMeta: metav1.ObjectMeta{
						Name:      testReplicaName,
						Namespace: testNamespace,
					},
					Spec: longhorn.ReplicaSpec{
						InstanceSpec: longhorn.InstanceSpec{
							VolumeName: testVolumeName,
							NodeID:     testNodeID,
						},
						DiskID: testDiskID,
					},
				},
			},
			startInformers: true,
			replica: &longhorn.Replica{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testReplicaName,
					Namespace: testNamespace,
				},
				Spec: longhorn.ReplicaSpec{
					InstanceSpec: longhorn.InstanceSpec{
						VolumeName: testVolumeName,
						NodeID:     testNodeID,
					},
					DiskID: testDiskID,
				},
			},
			expectError:      true,
			expectedErrorMsg: "already exists",
			validateResult: func(t *testing.T, ds *DataStore, created *longhorn.Replica, err error) {
				require.Error(t, err)
				assert.Nil(t, created)
				assert.Contains(t, err.Error(), "already exists")
			},
		},
		"failure-verification failed with cleanup (informer not synced)": {
			name:            "failure - verification failed with cleanup (informer not synced)",
			existingObjects: []runtime.Object{},
			startInformers:  false, // Don't start informers to simulate cache sync failure
			replica: &longhorn.Replica{
				ObjectMeta: metav1.ObjectMeta{
					Name:      testReplicaName,
					Namespace: testNamespace,
				},
				Spec: longhorn.ReplicaSpec{
					InstanceSpec: longhorn.InstanceSpec{
						VolumeName: testVolumeName,
						NodeID:     testNodeID,
					},
					DiskID: testDiskID,
				},
			},
			expectError:      true,
			expectedErrorMsg: "failed to verify the existence",
			validateResult: func(t *testing.T, ds *DataStore, created *longhorn.Replica, err error) {
				require.Error(t, err)
				assert.Nil(t, created)
				assert.Contains(t, err.Error(), "failed to verify the existence")

				// Verify cleanup was attempted - replica may still exist briefly
				fetchedReplica, fetchErr := ds.lhClient.LonghornV1beta2().Replicas(testNamespace).Get(context.TODO(), testReplicaName, metav1.GetOptions{})
				if fetchErr == nil {
					// If it still exists, it means the cleanup was initiated but not completed yet
					assert.NotNil(t, fetchedReplica)
				}
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ds := newTestDataStore(tc.existingObjects)

			var stopCh chan struct{}
			if tc.startInformers {
				stopCh = make(chan struct{})
				defer close(stopCh)

				err := startInformers(ds, stopCh)
				require.NoError(t, err, "Failed to start informers")
			}

			createdReplica, err := ds.CreateReplica(tc.replica)

			if tc.validateResult != nil {
				tc.validateResult(t, ds, createdReplica, err)
			} else {
				if tc.expectError {
					require.Error(t, err)
					assert.Nil(t, createdReplica)
					if tc.expectedErrorMsg != "" {
						assert.Contains(t, err.Error(), tc.expectedErrorMsg)
					}
				} else {
					require.NoError(t, err)
					assert.NotNil(t, createdReplica)
				}
			}
		})
	}
}

func TestGetVolumeCurrentEngineFrontendReturnsErrorWhenMissing(t *testing.T) {
	const (
		testNamespace  = "longhorn-system"
		testVolumeName = "test-volume"
	)

	lhClient := lhfake.NewSimpleClientset(&longhorn.Volume{ // nolint: staticcheck
		ObjectMeta: metav1.ObjectMeta{
			Name:      testVolumeName,
			Namespace: testNamespace,
		},
	}) // nolint: staticcheck
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)
	ds := NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	stopCh := make(chan struct{})
	defer close(stopCh)
	informerFactories.Start(stopCh)

	require.True(t, cache.WaitForCacheSync(stopCh,
		ds.VolumeInformer.HasSynced,
		ds.EngineFrontendInformer.HasSynced,
	))

	ef, err := ds.GetVolumeCurrentEngineFrontend(testVolumeName)
	require.Error(t, err)
	require.Nil(t, ef)
	require.Contains(t, err.Error(), "cannot find the current engine frontend")
}

func TestGetCurrentEngineAndExtrasIgnoresDeletingActiveEngine(t *testing.T) {
	deletionTime := metav1.Now()
	deletingEngine := &longhorn.Engine{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "deleting-engine",
			DeletionTimestamp: &deletionTime,
		},
		Spec: longhorn.EngineSpec{Active: true},
	}
	currentEngine := &longhorn.Engine{
		ObjectMeta: metav1.ObjectMeta{Name: "current-engine"},
		Spec:       longhorn.EngineSpec{Active: true},
	}

	engine, extras, err := GetCurrentEngineAndExtras(&longhorn.Volume{}, map[string]*longhorn.Engine{
		deletingEngine.Name: deletingEngine,
		currentEngine.Name:  currentEngine,
	})
	require.NoError(t, err)
	assert.Same(t, currentEngine, engine)
	require.Len(t, extras, 1)
	assert.Same(t, deletingEngine, extras[0])
}

func TestGetVolumeCurrentEngineDoesNotPromoteCachedEngine(t *testing.T) {
	const namespace = "longhorn-system"
	volume := &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: "volume", Namespace: namespace},
		Spec: longhorn.VolumeSpec{
			DataEngine:   longhorn.DataEngineTypeV2,
			NodeID:       "old-node",
			EngineNodeID: "target-node",
		},
		Status: longhorn.VolumeStatus{CurrentNodeID: "old-node", CurrentEngineNodeID: "old-node"},
	}
	deletionTime := metav1.Now()
	oldEngine := &longhorn.Engine{
		ObjectMeta: metav1.ObjectMeta{
			Name: "old-engine", Namespace: namespace,
			Labels: types.GetVolumeLabels(volume.Name), DeletionTimestamp: &deletionTime,
		},
		Spec: longhorn.EngineSpec{Active: true, InstanceSpec: longhorn.InstanceSpec{NodeID: "old-node"}},
	}
	targetEngine := &longhorn.Engine{
		ObjectMeta: metav1.ObjectMeta{
			Name: "target-engine", Namespace: namespace, Labels: types.GetVolumeLabels(volume.Name),
		},
		Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: "target-node"}},
	}
	factory := lhinformerfactory.NewSharedInformerFactory(lhfake.NewSimpleClientset(), 0) // nolint: staticcheck
	engineInformer := factory.Longhorn().V1beta2().Engines()
	volumeInformer := factory.Longhorn().V1beta2().Volumes()
	require.NoError(t, engineInformer.Informer().GetIndexer().Add(oldEngine))
	require.NoError(t, engineInformer.Informer().GetIndexer().Add(targetEngine))
	require.NoError(t, volumeInformer.Informer().GetIndexer().Add(volume))
	ds := &DataStore{namespace: namespace, engineLister: engineInformer.Lister(), volumeLister: volumeInformer.Lister()}

	engine, err := ds.GetVolumeCurrentEngine(volume.Name)
	require.NoError(t, err)
	assert.Equal(t, targetEngine.Name, engine.Name)
	assert.False(t, engine.Spec.Active)
	assert.False(t, targetEngine.Spec.Active, "selection must not promote the informer object")
	assert.True(t, oldEngine.Spec.Active)
	assert.Equal(t, "old-node", volume.Status.CurrentEngineNodeID)
}

func TestCurrentEngineSelectionWithSingleActiveEngineWithoutNodeID(t *testing.T) {
	for name, selectEngine := range map[string]func(*longhorn.Volume, map[string]*longhorn.Engine) (*longhorn.Engine, []*longhorn.Engine, error){
		"GetCurrentEngineAndExtras":    GetCurrentEngineAndExtras,
		"GetNewCurrentEngineAndExtras": GetNewCurrentEngineAndExtras,
	} {
		t.Run(name, func(t *testing.T) {
			for _, deleting := range []bool{false, true} {
				t.Run(fmt.Sprintf("deleting=%t", deleting), func(t *testing.T) {
					engine := &longhorn.Engine{
						ObjectMeta: metav1.ObjectMeta{Name: "engine"},
						Spec:       longhorn.EngineSpec{Active: true},
					}
					if deleting {
						deletionTime := metav1.Now()
						engine.DeletionTimestamp = &deletionTime
					}

					currentEngine, extras, err := selectEngine(&longhorn.Volume{}, map[string]*longhorn.Engine{
						engine.Name: engine,
					})
					if deleting {
						require.Error(t, err)
						assert.Contains(t, err.Error(), "cannot find the current engine")
						assert.Nil(t, currentEngine)
						return
					}
					require.NoError(t, err)
					assert.Same(t, engine, currentEngine)
					assert.Empty(t, extras)
				})
			}
		})
	}
}

func TestValidateSettingBlocksV2IMUpgradeStartTimeWhenActiveIMUExistsWithoutIMUC(t *testing.T) {
	const testNamespace = "longhorn-system"

	testCases := map[string]longhorn.InstanceManagerUpgradeStatus{
		"active relocating IMU": {
			State: longhorn.InstanceManagerUpgradeStateRelocatingEngines,
		},
		"pending IMU with startedAt": {
			State:     longhorn.InstanceManagerUpgradeStatePending,
			StartedAt: "2026-04-20T15:00:00Z",
		},
	}

	for name, status := range testCases {
		t.Run(name, func(t *testing.T) {
			lhClient := lhfake.NewSimpleClientset()                    // nolint:staticcheck
			kubeClient := fake.NewSimpleClientset()                    // nolint:staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint:staticcheck
			informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)

			ds := NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
			imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()

			imu := &longhorn.InstanceManagerUpgrade{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-imu",
					Namespace: testNamespace,
				},
				Spec: longhorn.InstanceManagerUpgradeSpec{
					NodeID:      "test-node-1",
					TargetImage: "im:target",
				},
				Status: status,
			}
			createdIMU, err := lhClient.LonghornV1beta2().InstanceManagerUpgrades(testNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
			require.NoError(t, err)
			require.NoError(t, imuIndexer.Add(createdIMU))

			err = ds.ValidateSetting(string(types.SettingNameInstanceManagerUpgradeStartTime), "2026-04-20T15:00:00Z")
			require.Error(t, err)
			assert.Contains(t, err.Error(), "actively in progress")
			assert.Contains(t, err.Error(), "IMU")
		})
	}
}

func TestValidateSettingRejectsUnsupportedV2InstanceManagerLiveUpgrade(t *testing.T) {
	const testNamespace = "longhorn-system"

	lhClient := lhfake.NewSimpleClientset()                    // nolint:staticcheck
	kubeClient := fake.NewSimpleClientset()                    // nolint:staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint:staticcheck
	informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)
	ds := NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

	currentVersion := &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name:      string(types.SettingNameCurrentLonghornVersion),
			Namespace: testNamespace,
			Annotations: map[string]string{
				types.GetLonghornLabelKey(types.V2InstanceManagerLiveUpgradeUnsupported): "true",
			},
		},
		Value: "v1.13.0",
	}
	created, err := lhClient.LonghornV1beta2().Settings(testNamespace).Create(context.TODO(), currentVersion, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, settingIndexer.Add(created))

	err = ds.ValidateSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"true"}`)
	require.Error(t, err)
	assert.Contains(t, err.Error(), types.MinimumLonghornVersionForV2InstanceManagerLiveUpgrade)

	require.NoError(t, ds.ValidateSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"false"}`))
}

func TestGetSettingValueExistedByDataEngineAllowsEmptyValue(t *testing.T) {
	const testNamespace = "longhorn-system"

	lhClient := lhfake.NewSimpleClientset()                    // nolint:staticcheck
	kubeClient := fake.NewSimpleClientset()                    // nolint:staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint:staticcheck
	informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)
	ds := NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

	setting := &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name:      string(types.SettingNameDataEngineLogFlags),
			Namespace: testNamespace,
		},
		Value: `{"v2":""}`,
	}
	created, err := lhClient.LonghornV1beta2().Settings(testNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, settingIndexer.Add(created))

	value, err := ds.GetSettingValueExistedByDataEngine(types.SettingNameDataEngineLogFlags, longhorn.DataEngineTypeV2)
	require.NoError(t, err)
	assert.Empty(t, value)
}

func TestGetVolumeEndpointNetwork(t *testing.T) {
	const (
		testNamespace  = "longhorn-system"
		testVolumeName = "test-volume"
	)

	tests := map[string]struct {
		volumeExists    bool
		volumeNetwork   string
		globalNetwork   string
		expectedNetwork string
		expectError     bool
	}{
		"volume network": {
			volumeExists:    true,
			volumeNetwork:   "kube-system/rwx-net-a",
			expectedNetwork: "kube-system/rwx-net-a",
		},
		"volume network over the global network": {
			volumeExists:    true,
			volumeNetwork:   "kube-system/rwx-net-a",
			globalNetwork:   "kube-system/rwx-net-b",
			expectedNetwork: "kube-system/rwx-net-a",
		},
		"global network when the volume has none": {
			volumeExists:    true,
			globalNetwork:   "kube-system/rwx-net-b",
			expectedNetwork: "kube-system/rwx-net-b",
		},
		"no network": {
			volumeExists: true,
		},
		"error when the volume is not found": {
			globalNetwork: "kube-system/rwx-net-b",
			expectError:   true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			lhClient := lhfake.NewSimpleClientset()                    // nolint:staticcheck
			kubeClient := fake.NewSimpleClientset()                    // nolint:staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint:staticcheck
			informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)
			ds := NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
			lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()

			if tc.volumeExists {
				require.NoError(t, lhInformers.Volumes().Informer().GetIndexer().Add(&longhorn.Volume{
					ObjectMeta: metav1.ObjectMeta{Name: testVolumeName, Namespace: testNamespace},
					Spec:       longhorn.VolumeSpec{EndpointNetwork: tc.volumeNetwork},
				}))
			}
			require.NoError(t, lhInformers.Settings().Informer().GetIndexer().Add(&longhorn.Setting{
				ObjectMeta: metav1.ObjectMeta{
					Name:      string(types.SettingNameEndpointNetworkForRWXVolume),
					Namespace: testNamespace,
				},
				Value: tc.globalNetwork,
			}))

			network, err := ds.GetVolumeEndpointNetwork(testVolumeName)
			if tc.expectError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expectedNetwork, network)
		})
	}
}

func TestAreRWXVolumesOnEndpointNetworkSettingDetached(t *testing.T) {
	const (
		testNamespace  = "longhorn-system"
		testVolumeName = "test-volume"
	)

	tests := map[string]struct {
		volumeNetwork string
		attached      bool
		expected      bool
	}{
		"attached volume on the setting": {
			attached: true,
		},
		"attached volume with its own network": {
			volumeNetwork: "kube-system/rwx-net-a",
			attached:      true,
			expected:      true,
		},
		"detached volume on the setting": {
			expected: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			lhClient := lhfake.NewSimpleClientset()                    // nolint:staticcheck
			kubeClient := fake.NewSimpleClientset()                    // nolint:staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint:staticcheck
			informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)
			ds := NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
			lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()

			require.NoError(t, lhInformers.Volumes().Informer().GetIndexer().Add(&longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{Name: testVolumeName, Namespace: testNamespace},
				Spec: longhorn.VolumeSpec{
					AccessMode:      longhorn.AccessModeReadWriteMany,
					EndpointNetwork: tc.volumeNetwork,
				},
			}))
			if tc.attached {
				require.NoError(t, lhInformers.VolumeAttachments().Informer().GetIndexer().Add(&longhorn.VolumeAttachment{
					ObjectMeta: metav1.ObjectMeta{
						Name:      types.GetLHVolumeAttachmentNameFromVolumeName(testVolumeName),
						Namespace: testNamespace,
					},
					Spec: longhorn.VolumeAttachmentSpec{
						AttachmentTickets: map[string]*longhorn.AttachmentTicket{"ticket": {ID: "ticket"}},
					},
				}))
			}

			detached, err := ds.AreRWXVolumesOnEndpointNetworkSettingDetached()
			require.NoError(t, err)
			assert.Equal(t, tc.expected, detached)
		})
	}
}

func TestIsSameImageReference(t *testing.T) {
	tests := map[string]struct {
		running string
		target  string
		expect  bool
	}{
		"same reference":        {"longhornio/im:v1", "longhornio/im:v1", true},
		"normalized repository": {"docker.io/longhornio/im:v1", "longhornio/im:v1", true},
		"another tag":           {"longhornio/im:v1-head", "longhornio/im:v1", false},
		"another repository":    {"registry.example.com/longhornio/im:v1", "longhornio/im:v1", false},
		"image ID":              {"sha256:" + strings.Repeat("a", 64), "longhornio/im:v1", false},
	}
	for name, tt := range tests {
		assert.Equal(t, tt.expect, isSameImageReference(tt.running, tt.target), name)
	}
}

// TestEngineFrontendReadsUseInformerCache covers longhorn/longhorn#14679: EngineFrontend reads must come from the
// informer cache like every other Longhorn resource. Each running EngineFrontend's monitor reads its object every
// sync, so reading from the API server put a GET per EngineFrontend every few seconds on the control plane.
func TestEngineFrontendReadsUseInformerCache(t *testing.T) {
	const (
		namespace  = "longhorn-system"
		volumeName = "volume"
	)
	cached := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{Name: "volume-ef", Namespace: namespace, Labels: types.GetVolumeLabels(volumeName)},
	}

	// The API server has no EngineFrontend, so only a read from the cache finds it.
	lhClient := lhfake.NewSimpleClientset() // nolint: staticcheck
	factory := lhinformerfactory.NewSharedInformerFactory(lhClient, 0)
	engineFrontendInformer := factory.Longhorn().V1beta2().EngineFrontends()
	require.NoError(t, engineFrontendInformer.Informer().GetIndexer().Add(cached))
	ds := &DataStore{namespace: namespace, lhClient: lhClient, engineFrontendLister: engineFrontendInformer.Lister()}

	t.Run("get", func(t *testing.T) {
		ef, err := ds.GetEngineFrontendRO(cached.Name)
		require.NoError(t, err)
		assert.Same(t, cached, ef)

		ef, err = ds.GetEngineFrontend(cached.Name)
		require.NoError(t, err)
		assert.NotSame(t, cached, ef, "GetEngineFrontend must return a copy of the cached object")
	})

	t.Run("list by volume", func(t *testing.T) {
		efs, err := ds.ListEngineFrontendsByVolumeRO(volumeName)
		require.NoError(t, err)
		require.Len(t, efs, 1)
		assert.Same(t, cached, efs[0])
	})

	t.Run("list", func(t *testing.T) {
		efs, err := ds.ListEngineFrontends()
		require.NoError(t, err)
		require.Contains(t, efs, cached.Name)
		assert.NotSame(t, cached, efs[cached.Name], "ListEngineFrontends must return copies of the cached objects")
	})
}

func TestGetVolumeCurrentEngineFrontendDoesNotPromoteCachedEngineFrontend(t *testing.T) {
	const namespace = "longhorn-system"
	volume := &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{Name: "volume", Namespace: namespace},
		Spec:       longhorn.VolumeSpec{DataEngine: longhorn.DataEngineTypeV2, NodeID: "target-node"},
		Status:     longhorn.VolumeStatus{CurrentNodeID: "target-node"},
	}
	// No EngineFrontend is active, so selection falls back to node matching,
	// which promotes the picked EngineFrontend.
	cachedEF := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{Name: "target-ef", Namespace: namespace, Labels: types.GetVolumeLabels(volume.Name)},
		Spec:       longhorn.EngineFrontendSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: "target-node"}},
	}
	factory := lhinformerfactory.NewSharedInformerFactory(lhfake.NewSimpleClientset(), 0) // nolint: staticcheck
	engineFrontendInformer := factory.Longhorn().V1beta2().EngineFrontends()
	volumeInformer := factory.Longhorn().V1beta2().Volumes()
	require.NoError(t, engineFrontendInformer.Informer().GetIndexer().Add(cachedEF))
	require.NoError(t, volumeInformer.Informer().GetIndexer().Add(volume))
	ds := &DataStore{namespace: namespace, engineFrontendLister: engineFrontendInformer.Lister(), volumeLister: volumeInformer.Lister()}

	ef, err := ds.GetVolumeCurrentEngineFrontend(volume.Name)
	require.NoError(t, err)
	assert.Equal(t, cachedEF.Name, ef.Name)
	assert.NotSame(t, cachedEF, ef)
	assert.True(t, ef.Spec.Active)
	assert.False(t, cachedEF.Spec.Active, "selection must not promote the informer object")

	efs, err := ds.ListEngineFrontends()
	require.NoError(t, err)
	assert.False(t, efs[cachedEF.Name].Spec.Active, "readers of the cache must not see the in-memory promotion")
}

// TestListVolumePDBProtectedHealthyReplicasROSkipsReplicaOnDeletedNode covers longhorn/longhorn#10833:
// a replica left on a deleted Kubernetes node must not hide the PDB protected replica on another node.
func TestListVolumePDBProtectedHealthyReplicasROSkipsReplicaOnDeletedNode(t *testing.T) {
	const (
		namespace  = "longhorn-system"
		volumeName = "volume"
		nodeName   = "node"
		imName     = "instance-manager"
	)
	newReplica := func(name, nodeID string) *longhorn.Replica {
		return &longhorn.Replica{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: types.GetVolumeLabels(volumeName)},
			Spec: longhorn.ReplicaSpec{
				InstanceSpec: longhorn.InstanceSpec{VolumeName: volumeName, NodeID: nodeID},
				HealthyAt:    "2026-01-01T00:00:00Z",
			},
			Status: longhorn.ReplicaStatus{InstanceStatus: longhorn.InstanceStatus{InstanceManagerName: imName}},
		}
	}

	lhClient := lhfake.NewSimpleClientset() // nolint: staticcheck
	kubeClient := fake.NewSimpleClientset() // nolint: staticcheck
	lhFactory := lhinformerfactory.NewSharedInformerFactory(lhClient, 0)
	kubeFactory := informers.NewSharedInformerFactory(kubeClient, 0)
	replicaInformer := lhFactory.Longhorn().V1beta2().Replicas()
	instanceManagerInformer := lhFactory.Longhorn().V1beta2().InstanceManagers()
	kubeNodeInformer := kubeFactory.Core().V1().Nodes()
	pdbInformer := kubeFactory.Policy().V1().PodDisruptionBudgets()

	require.NoError(t, replicaInformer.Informer().GetIndexer().Add(newReplica("replica", nodeName)))
	require.NoError(t, replicaInformer.Informer().GetIndexer().Add(newReplica("replica-on-deleted-node", "deleted-node")))
	require.NoError(t, instanceManagerInformer.Informer().GetIndexer().Add(&longhorn.InstanceManager{
		ObjectMeta: metav1.ObjectMeta{Name: imName, Namespace: namespace},
		Status:     longhorn.InstanceManagerStatus{CurrentState: longhorn.InstanceManagerStateRunning},
	}))
	require.NoError(t, kubeNodeInformer.Informer().GetIndexer().Add(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName},
	}))
	require.NoError(t, pdbInformer.Informer().GetIndexer().Add(&policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: imName, Namespace: namespace},
	}))

	ds := &DataStore{
		namespace:                 namespace,
		replicaLister:             replicaInformer.Lister(),
		instanceManagerLister:     instanceManagerInformer.Lister(),
		kubeNodeLister:            kubeNodeInformer.Lister(),
		podDisruptionBudgetLister: pdbInformer.Lister(),
	}

	replicas, err := ds.ListVolumePDBProtectedHealthyReplicasRO(volumeName)
	require.NoError(t, err)
	require.Len(t, replicas, 1)
	assert.Contains(t, replicas, "replica")
}

// hostlessJoiner runs host namespace functions in the test process, so the
// filesystem-type default disk can be created under t.TempDir().
type hostlessJoiner struct{}

func (hostlessJoiner) Revert() error { return nil }

func (hostlessJoiner) Run(fn func() (any, error)) (any, error) { return fn() }

func defaultDataPathValue(t *testing.T, v1, v2 string) string {
	t.Helper()
	value, err := json.Marshal(map[longhorn.DataEngineType]string{
		longhorn.DataEngineTypeV1: v1,
		longhorn.DataEngineTypeV2: v2,
	})
	require.NoError(t, err)
	return string(value)
}

// setTestKubeNodes backs the Kubernetes node lister of ds with the given nodes.
func setTestKubeNodes(t *testing.T, ds *DataStore, nodes ...*corev1.Node) {
	t.Helper()
	nodeInformer := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0).Core().V1().Nodes() // nolint: staticcheck
	for _, node := range nodes {
		require.NoError(t, nodeInformer.Informer().GetIndexer().Add(node))
	}
	ds.kubeNodeLister = nodeInformer.Lister()
}

// addTestSettings stores the non-empty values in the setting informer cache;
// settings with an empty value fall back to their defaults.
func addTestSettings(t *testing.T, ds *DataStore, indexer cache.Indexer, values map[types.SettingName]string) {
	t.Helper()
	for name, value := range values {
		if value == "" {
			continue
		}
		require.NoError(t, indexer.Add(&longhorn.Setting{
			ObjectMeta: metav1.ObjectMeta{Name: string(name), Namespace: ds.namespace},
			Value:      value,
		}))
	}
}

// A legacy single default-data-path from Helm must be split by format rather than
// broadcast to both data engines; otherwise V2 gets a directory, fails validation
// and the manager cannot start.
func TestApplyCustomizedDefaultDataPathLegacyValue(t *testing.T) {
	original, ok := types.GetSettingDefinition(types.SettingNameDefaultDataPath)
	require.True(t, ok)
	t.Cleanup(func() { types.SetSettingDefinition(types.SettingNameDefaultDataPath, original) })

	for _, tc := range []struct {
		name        string
		raw         string
		wantDefault string
		wantErr     string
	}{
		{name: "legacy directory becomes the V1 path", raw: "/mnt/disk", wantDefault: defaultDataPathValue(t, "/mnt/disk", "")},
		{name: "legacy device path becomes the V2 path", raw: "/dev/sdb", wantDefault: defaultDataPathValue(t, "", "/dev/sdb")},
		{name: "legacy BDF address becomes the V2 path", raw: "0000:00:1e.0", wantDefault: defaultDataPathValue(t, "", "0000:00:1e.0")},
		{name: "legacy value with trailing newline is trimmed", raw: "/mnt/disk\n", wantDefault: defaultDataPathValue(t, "/mnt/disk", "")},
		{name: "JSON value is kept per engine", raw: `{"v2":"/dev/sdb","v1":"/mnt/disk"}`, wantDefault: defaultDataPathValue(t, "/mnt/disk", "/dev/sdb")},
		{name: "malformed JSON is rejected", raw: `{"v1":"/mnt/disk","v2":"/dev/sdb",}`, wantErr: "invalid JSON value"},
		{name: "non-string JSON value is rejected", raw: `{"v1":123,"v2":""}`, wantErr: "failed to parse JSON-formatted value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			types.SetSettingDefinition(types.SettingNameDefaultDataPath, original)

			ds := &DataStore{}
			err := ds.applyCustomizedDefaultSettingsToDefinitions(map[string]string{
				string(types.SettingNameDefaultDataPath): tc.raw,
			})

			definition, ok := types.GetSettingDefinition(types.SettingNameDefaultDataPath)
			require.True(t, ok)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				assert.Equal(t, original.Default, definition.Default, "a rejected value must not replace the default")
				return
			}
			require.NoError(t, err)
			assert.JSONEq(t, tc.wantDefault, definition.Default)
		})
	}
}

func TestGetDefaultDataPathIfEnabled(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		value                string // empty leaves default-data-path unset
		v1Enabled, v2Enabled string // empty leaves the setting unset
		wantV1, wantV2       string
		wantErr              string
	}{
		{name: "definition default", v2Enabled: "true", wantV1: types.DefaultDiskDataPathV1},
		{name: "both empty uses the V1 default", value: `{"v1":"","v2":""}`, v2Enabled: "true",
			wantV1: types.DefaultDiskDataPathV1},
		{name: "empty V1 with V2 path", value: `{"v1":"","v2":"/dev/sdb"}`, v2Enabled: "true",
			wantV1: types.DefaultDiskDataPathV1, wantV2: "/dev/sdb"},
		{name: "custom paths", value: `{"v1":"/mnt/disk","v2":"0000:00:1e.0"}`, v2Enabled: "true",
			wantV1: "/mnt/disk", wantV2: "0000:00:1e.0"},
		{name: "V1 disabled ignores the V1 path", value: `{"v1":"","v2":"/dev/sdb"}`, v1Enabled: "false", v2Enabled: "true",
			wantV2: "/dev/sdb"},
		{name: "V2 disabled ignores the V2 path", value: `{"v1":"","v2":"/dev/sdb"}`, v2Enabled: "false",
			wantV1: types.DefaultDiskDataPathV1},
		{name: "V2 setting unset defaults to disabled", value: `{"v1":"/mnt/disk","v2":"/dev/sdb"}`,
			wantV1: "/mnt/disk"},
		{name: "unconverted legacy value", value: "/mnt/disk", wantErr: "failed to parse JSON-formatted value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds, _, indexer := newSettingTestDataStore(t, nil)
			addTestSettings(t, ds, indexer, map[types.SettingName]string{
				types.SettingNameDefaultDataPath: tc.value,
				types.SettingNameV1DataEngine:    tc.v1Enabled,
				types.SettingNameV2DataEngine:    tc.v2Enabled,
			})

			v1, err := ds.getDefaultDataPathIfEnabled(longhorn.DataEngineTypeV1)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantV1, v1)

			v2, err := ds.getDefaultDataPathIfEnabled(longhorn.DataEngineTypeV2)
			require.NoError(t, err)
			require.Equal(t, tc.wantV2, v2)
		})
	}
}

func TestCreateDefaultDisks(t *testing.T) {
	origJoiner := lhns.NewJoiner
	t.Cleanup(func() { lhns.NewJoiner = origJoiner })
	lhns.NewJoiner = func(string, time.Duration) (lhns.JoinerInterface, error) {
		return hostlessJoiner{}, nil
	}

	const (
		tempDir    = "<dir>"
		bdfAddress = "0000:00:1e.0"
		// Does not exist on the test host; V2 paths are used as is without probing.
		missingDevice = "/dev/disk/by-id/longhorn-test-missing-device"
		testNodeName  = "test-node"
	)

	for _, tc := range []struct {
		name string
		// v1 and v2 are the per-data-engine values of default-data-path.
		// tempDir is replaced with a temporary directory.
		v1, v2 string
		// rawValue, when set, is stored as default-data-path instead of v1 and v2.
		rawValue string
		// Setting values; an empty string leaves the setting unset so the default applies.
		v1Enabled   string
		v2Enabled   string
		reservedPct string
		// v1IsFile replaces the V1 path with a regular file, so creating the disk fails.
		v1IsFile bool
		// v2DisabledOnNode labels the Kubernetes node to disable the V2 Data Engine.
		v2DisabledOnNode    bool
		initiatorOnlyOnNode bool
		// noKubeNode leaves the Kubernetes node out of the lister.
		noKubeNode bool
		wantFS     bool
		wantBlock  string // path of the expected block-type disk; empty means none
		wantErr    string
	}{
		// An empty V1 path with V1 enabled resolves to DefaultDiskDataPathV1, which is
		// covered by TestGetDefaultDataPathIfEnabled so that no host directory is created here.
		{name: "V1 only with V2 disabled", v1: tempDir, v2Enabled: "false", wantFS: true},
		{name: "V1 only with V2 enabled", v1: tempDir, v2Enabled: "true", wantFS: true},
		{name: "V2 path ignored when V2 disabled", v1: tempDir, v2: bdfAddress, v2Enabled: "false", wantFS: true},
		{name: "V2 path ignored when V2 setting unset", v1: tempDir, v2: bdfAddress, wantFS: true},
		{name: "both disks with BDF address", v1: tempDir, v2: bdfAddress, v2Enabled: "true",
			wantFS: true, wantBlock: bdfAddress},
		{name: "both disks with device path", v1: tempDir, v2: missingDevice, v2Enabled: "true",
			wantFS: true, wantBlock: missingDevice},
		{name: "V2 only with V1 and V2 disabled creates no disk", v2: bdfAddress, v1Enabled: "false", v2Enabled: "false"},
		{name: "both empty with V1 disabled creates no disk", v1Enabled: "false", v2Enabled: "true"},
		{name: "V2 disabled on node skips the block disk", v1: tempDir, v2: bdfAddress, v2Enabled: "true",
			v2DisabledOnNode: true, wantFS: true},
		{name: "v2 initiator-only node skips the block disk", v1: tempDir, v2: bdfAddress, v2Enabled: "true",
			initiatorOnlyOnNode: true, wantFS: true},
		{name: "missing Kubernetes node", v1: tempDir, v2: bdfAddress, v2Enabled: "true", noKubeNode: true,
			wantErr: "failed to check whether the V2 Data Engine is disabled on node"},
		// The node is only looked up when a block-type disk would be created.
		{name: "missing Kubernetes node ignored without V2 path", v1: tempDir, v2Enabled: "true", noKubeNode: true,
			wantFS: true},
		{name: "zero storage reserved percentage", v1: tempDir, reservedPct: "0", wantFS: true},
		{name: "filesystem disk creation failure", v1: tempDir, v1IsFile: true, v2: bdfAddress, v2Enabled: "true",
			wantErr: "failed to create default v1 disk for path"},
		{name: "invalid storage reserved percentage", v1: tempDir, reservedPct: "invalid", wantErr: "invalid syntax"},
		{name: "invalid V2 Data Engine setting", v1: tempDir, v2Enabled: "invalid", wantErr: "invalid syntax"},
		{name: "V1 path ignored when V1 disabled", v1: tempDir, v1Enabled: "false"},
		{name: "V2 only when V1 disabled", v1: tempDir, v2: bdfAddress, v1Enabled: "false", v2Enabled: "true",
			wantBlock: bdfAddress},
		{name: "both engines disabled creates no disk", v1: tempDir, v2: bdfAddress, v1Enabled: "false", v2Enabled: "false"},
		// The reserved percentage is only read for the V1 disk.
		{name: "invalid storage reserved percentage ignored when V1 disabled", v1: tempDir, v1Enabled: "false",
			reservedPct: "invalid"},
		{name: "invalid V1 Data Engine setting", v1: tempDir, v1Enabled: "invalid", wantErr: "invalid syntax"},
		// A legacy single value that was not converted by the upgrade cannot be read per data engine.
		{name: "unconverted legacy value", rawValue: "/mnt/disk", wantErr: "failed to parse JSON-formatted value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds, _, indexer := newSettingTestDataStore(t, nil)

			v1 := tc.v1
			if v1 == tempDir {
				v1 = t.TempDir()
			}
			if tc.v1IsFile {
				v1 = filepath.Join(v1, "not-a-directory")
				require.NoError(t, os.WriteFile(v1, nil, 0644))
			}
			dataPath := tc.rawValue
			if dataPath == "" {
				dataPath = defaultDataPathValue(t, v1, tc.v2)
			}

			addTestSettings(t, ds, indexer, map[types.SettingName]string{
				types.SettingNameDefaultDataPath:                         dataPath,
				types.SettingNameV1DataEngine:                            tc.v1Enabled,
				types.SettingNameV2DataEngine:                            tc.v2Enabled,
				types.SettingNameStorageReservedPercentageForDefaultDisk: tc.reservedPct,
			})

			kubeNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: testNodeName}}
			if tc.v2DisabledOnNode {
				kubeNode.Labels = map[string]string{types.NodeDisableV2DataEngineLabelKey: types.NodeDisableV2DataEngineLabelKeyTrue}
			}
			if tc.initiatorOnlyOnNode {
				kubeNode.Labels = map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}
			}
			if tc.noKubeNode {
				setTestKubeNodes(t, ds)
			} else {
				setTestKubeNodes(t, ds, kubeNode)
			}

			disks, err := ds.CreateDefaultDisks(testNodeName)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, disks)
				return
			}
			require.NoError(t, err)

			var fsDisks, blockDisks []longhorn.DiskSpec
			for name, disk := range disks {
				require.True(t, strings.HasPrefix(name, types.DefaultDiskPrefix), "disk name %v", name)
				require.True(t, disk.AllowScheduling, "disk %v", name)
				require.Equal(t, []string{}, disk.Tags, "disk %v", name)
				switch disk.Type {
				case longhorn.DiskTypeFilesystem:
					fsDisks = append(fsDisks, disk)
				case longhorn.DiskTypeBlock:
					blockDisks = append(blockDisks, disk)
				default:
					t.Fatalf("unexpected disk type %v for disk %v", disk.Type, name)
				}
			}

			if tc.wantFS {
				require.Len(t, fsDisks, 1)
				require.Equal(t, v1, fsDisks[0].Path)
				require.Equal(t, longhorn.DiskDriverNone, fsDisks[0].DiskDriver)
				require.DirExists(t, filepath.Join(v1, util.ReplicaDirectory))
				if tc.reservedPct == "0" {
					require.Zero(t, fsDisks[0].StorageReserved)
				} else {
					// Default storage-reserved-percentage-for-default-disk is 30.
					require.Positive(t, fsDisks[0].StorageReserved)
				}
			} else {
				require.Empty(t, fsDisks)
				if v1 != "" {
					require.NoDirExists(t, filepath.Join(v1, util.ReplicaDirectory))
				}
			}

			if tc.wantBlock != "" {
				require.Len(t, blockDisks, 1)
				require.Equal(t, tc.wantBlock, blockDisks[0].Path)
				require.Equal(t, longhorn.DiskDriverAuto, blockDisks[0].DiskDriver)
				require.Zero(t, blockDisks[0].StorageReserved)
			} else {
				require.Empty(t, blockDisks)
			}
		})
	}
}

func TestVolumeHookPolicyAccessors(t *testing.T) {
	newPolicy := func(namespace, name string) *longhorn.VolumeHookPolicy {
		return &longhorn.VolumeHookPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
	}
	factory := lhinformerfactory.NewSharedInformerFactory(lhfake.NewClientset(), 0)
	informer := factory.Longhorn().V1beta2().VolumeHookPolicies()
	for _, policy := range []*longhorn.VolumeHookPolicy{
		newPolicy("app-a", "mongo"),
		newPolicy("app-a", "postgres"),
		newPolicy("app-b", "mongo"),
	} {
		require.NoError(t, informer.Informer().GetIndexer().Add(policy))
	}
	ds := &DataStore{namespace: "longhorn-system", volumeHookPolicyLister: informer.Lister()}

	getTests := map[string]struct {
		namespace, name string
		wantNamespace   string // empty means an error is expected
		wantNotFound    bool
	}{
		"get is scoped to the given namespace": {
			namespace: "app-b", name: "mongo",
			wantNamespace: "app-b",
		},
		"get does not see other namespaces": {
			namespace: "app-b", name: "postgres",
			wantNotFound: true,
		},
		"get never falls back to the manager namespace": {
			namespace: "", name: "mongo",
		},
	}
	for name, tc := range getTests {
		t.Run(name, func(t *testing.T) {
			policy, err := ds.GetVolumeHookPolicyRO(tc.namespace, tc.name)
			if tc.wantNamespace != "" {
				require.NoError(t, err)
				assert.Equal(t, tc.wantNamespace, policy.Namespace)
				return
			}
			require.Error(t, err)
			assert.Equal(t, tc.wantNotFound, apierrors.IsNotFound(err))
		})
	}

	listTests := map[string]struct {
		namespace string
		all       bool
		wantLen   int
		wantErr   bool
	}{
		"list by namespace": {namespace: "app-a", wantLen: 2},
		"list never falls back to the manager namespace": {namespace: "", wantErr: true},
		"list all namespaces":                            {all: true, wantLen: 3},
	}
	for name, tc := range listTests {
		t.Run(name, func(t *testing.T) {
			var policies []*longhorn.VolumeHookPolicy
			var err error
			if tc.all {
				policies, err = ds.ListAllVolumeHookPoliciesRO()
			} else {
				policies, err = ds.ListVolumeHookPoliciesRO(tc.namespace)
			}
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Len(t, policies, tc.wantLen)
		})
	}
}

func TestResolveVolumeHookPolicyForVolume(t *testing.T) {
	newPolicy := func(namespace, name string, pvcLabels map[string]string) *longhorn.VolumeHookPolicy {
		return &longhorn.VolumeHookPolicy{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Generation: 3},
			Spec:       longhorn.VolumeHookPolicySpec{PVCSelector: &metav1.LabelSelector{MatchLabels: pvcLabels}},
		}
	}
	newNamePolicy := func(namespace, name string, pvcNames ...string) *longhorn.VolumeHookPolicy {
		return &longhorn.VolumeHookPolicy{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Generation: 3},
			Spec:       longhorn.VolumeHookPolicySpec{PVCNames: pvcNames},
		}
	}
	newPVC := func(namespace, name string, labels map[string]string) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Labels: labels}}
	}
	newVolume := func(name, namespace, pvcName string) *longhorn.Volume {
		return &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "longhorn-system"},
			Status: longhorn.VolumeStatus{KubernetesStatus: longhorn.KubernetesStatus{
				Namespace: namespace, PVCName: pvcName,
			}},
		}
	}

	lhFactory := lhinformerfactory.NewSharedInformerFactory(lhfake.NewClientset(), 0)
	policyInformer := lhFactory.Longhorn().V1beta2().VolumeHookPolicies()
	for _, policy := range []*longhorn.VolumeHookPolicy{
		newPolicy("app", "mongo", map[string]string{"app": "mongo"}),
		newPolicy("app", "postgres", map[string]string{"app": "postgres"}),
		newPolicy("app", "postgres-dup", map[string]string{"app": "postgres"}),
		newPolicy("other", "mongo", map[string]string{"app": "mongo"}),
		newNamePolicy("app", "redis-by-name", "data-redis-0", "data-redis-1"),
		newNamePolicy("app", "mysql-by-name", "mysql-data"),
		newNamePolicy("other", "redis-by-name", "data-redis-0"),
	} {
		require.NoError(t, policyInformer.Informer().GetIndexer().Add(policy))
	}
	kubeFactory := informers.NewSharedInformerFactory(fake.NewClientset(), 0)
	pvcInformer := kubeFactory.Core().V1().PersistentVolumeClaims()
	for _, pvc := range []*corev1.PersistentVolumeClaim{
		newPVC("app", "mongo-data", map[string]string{"app": "mongo"}),
		newPVC("app", "postgres-data", map[string]string{"app": "postgres"}),
		newPVC("app", "unlabeled", nil),
		newPVC("app", "data-redis-1", nil),
		newPVC("app", "mysql-data", map[string]string{"app": "mongo"}),
	} {
		require.NoError(t, pvcInformer.Informer().GetIndexer().Add(pvc))
	}
	ds := &DataStore{
		namespace:                   "longhorn-system",
		volumeHookPolicyLister:      policyInformer.Lister(),
		persistentVolumeClaimLister: pvcInformer.Lister(),
	}
	resolutionReason := func(t *testing.T, err error) snapshothook.AdmissionFailureReason {
		var resolution *snapshothook.PolicyResolutionError
		require.ErrorAs(t, err, &resolution)
		return resolution.Reason
	}

	historical := newVolume("vol-history", "app", "mongo-data")
	historical.Status.KubernetesStatus.LastPVCRefAt = "2026-01-01T00:00:00Z"

	tests := map[string]struct {
		volume          *longhorn.Volume
		wantPolicy      string // namespaced name; empty means an error is expected
		wantReason      snapshothook.AdmissionFailureReason
		wantErrContains []string
	}{
		"exactly one match in the PVC's namespace": {
			volume:     newVolume("vol-mongo", "app", "mongo-data"),
			wantPolicy: "app/mongo",
		},
		"pvcNames covers an unlabeled PVC in the policy's namespace": {
			volume:     newVolume("vol-redis", "app", "data-redis-1"),
			wantPolicy: "app/redis-by-name",
		},
		"no match names the volume and PVC": {
			volume:          newVolume("vol-plain", "app", "unlabeled"),
			wantReason:      snapshothook.AdmissionFailureNoPolicy,
			wantErrContains: []string{"vol-plain", "app/unlabeled"},
		},
		"several matches name every policy": {
			volume:          newVolume("vol-pg", "app", "postgres-data"),
			wantReason:      snapshothook.AdmissionFailureMultiplePolicies,
			wantErrContains: []string{"app/postgres, app/postgres-dup"},
		},
		"a name policy and a selector policy on the same PVC are two policies": {
			volume:          newVolume("vol-mysql", "app", "mysql-data"),
			wantReason:      snapshothook.AdmissionFailureMultiplePolicies,
			wantErrContains: []string{"app/mongo, app/mysql-by-name"},
		},
		"a volume without a PVC cannot be a hooked member": {
			volume:     newVolume("vol-detached", "", ""),
			wantReason: snapshothook.AdmissionFailureNoPVC,
		},
		"a historical PVC reference does not count as a PVC": {
			volume:     historical,
			wantReason: snapshothook.AdmissionFailureNoPVC,
		},
		"PVC missing from cache": {
			volume:          newVolume("vol-gone", "app", "gone"),
			wantReason:      snapshothook.AdmissionFailureNoPVC,
			wantErrContains: []string{"does not exist"},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			policy, err := ds.ResolveVolumeHookPolicyForVolume(tc.volume)
			if tc.wantPolicy != "" {
				require.NoError(t, err)
				assert.Equal(t, tc.wantPolicy, snapshothook.PolicyNamespacedName(policy))
				assert.NotZero(t, policy.Generation, "the resolved policy must carry its metadata")
				return
			}
			require.Error(t, err)
			assert.Equal(t, tc.wantReason, resolutionReason(t, err))
			for _, want := range tc.wantErrContains {
				assert.Contains(t, err.Error(), want)
			}
		})
	}
}

func TestGetReadyNodeDiskForBackingImage(t *testing.T) {
	const namespace = "longhorn-system"
	newNode := func(name string, diskUUIDs ...string) *longhorn.Node {
		node := &longhorn.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
			Spec:       longhorn.NodeSpec{AllowScheduling: true, Disks: map[string]longhorn.DiskSpec{}},
			Status: longhorn.NodeStatus{
				Conditions: []longhorn.Condition{{Type: longhorn.NodeConditionTypeSchedulable, Status: longhorn.ConditionStatusTrue}},
				DiskStatus: map[string]*longhorn.DiskStatus{},
			},
		}
		for _, diskUUID := range diskUUIDs {
			node.Spec.Disks[diskUUID] = longhorn.DiskSpec{Type: longhorn.DiskTypeFilesystem, AllowScheduling: true}
			node.Status.DiskStatus[diskUUID] = &longhorn.DiskStatus{
				DiskUUID:   diskUUID,
				Conditions: []longhorn.Condition{{Type: longhorn.DiskConditionTypeSchedulable, Status: longhorn.ConditionStatusTrue}},
			}
		}
		return node
	}

	for _, tc := range []struct {
		name         string
		nodes        []*longhorn.Node
		kubeLabels   map[string]map[string]string
		nodeSelector string
		copyDisks    []string
		evictDisks   []string
		wantNode     string
		wantErr      error
	}{
		{
			name:      "prefer a node without a copy",
			nodes:     []*longhorn.Node{newNode("node-1", "disk-1a", "disk-1b"), newNode("node-2", "disk-2a")},
			copyDisks: []string{"disk-1a"},
			wantNode:  "node-2",
		},
		{
			name:      "fall back to a node with a copy",
			nodes:     []*longhorn.Node{newNode("node-1", "disk-1a", "disk-1b"), newNode("node-2", "disk-2a")},
			copyDisks: []string{"disk-1a", "disk-2a"},
			wantNode:  "node-1",
		},
		{
			name:       "a copy being evicted does not hold its node",
			nodes:      []*longhorn.Node{newNode("node-1", "disk-1a", "disk-1b"), newNode("node-2", "disk-2a", "disk-2b")},
			copyDisks:  []string{"disk-2a"},
			evictDisks: []string{"disk-1a"},
			wantNode:   "node-1",
		},
		{
			name:         "skip a node outside the system managed components node selector",
			nodes:        []*longhorn.Node{newNode("node-1", "disk-1a"), newNode("node-2", "disk-2a")},
			kubeLabels:   map[string]map[string]string{"node-1": {}, "node-2": {"storage": "true"}},
			nodeSelector: "storage:true",
			wantNode:     "node-2",
		},
		{
			name:         "no node in the system managed components node selector",
			nodes:        []*longhorn.Node{newNode("node-1", "disk-1a")},
			kubeLabels:   map[string]map[string]string{"node-1": {}},
			nodeSelector: "storage:true",
			wantErr:      ErrNoReadyNodeDisk,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			factory := lhinformerfactory.NewSharedInformerFactory(lhfake.NewSimpleClientset(), 0) // nolint: staticcheck
			nodeInformer := factory.Longhorn().V1beta2().Nodes()
			settingInformer := factory.Longhorn().V1beta2().Settings()
			for _, node := range tc.nodes {
				require.NoError(t, nodeInformer.Informer().GetIndexer().Add(node))
			}
			ds := &DataStore{namespace: namespace, nodeLister: nodeInformer.Lister(), settingLister: settingInformer.Lister()}
			addTestSettings(t, ds, settingInformer.Informer().GetIndexer(), map[types.SettingName]string{
				types.SettingNameSystemManagedComponentsNodeSelector: tc.nodeSelector,
			})
			kubeNodes := []*corev1.Node{}
			for name, nodeLabels := range tc.kubeLabels {
				kubeNodes = append(kubeNodes, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: nodeLabels}})
			}
			setTestKubeNodes(t, ds, kubeNodes...)

			bi := &longhorn.BackingImage{Spec: longhorn.BackingImageSpec{DiskFileSpecMap: map[string]*longhorn.BackingImageDiskFileSpec{}}}
			for _, diskUUID := range tc.copyDisks {
				bi.Spec.DiskFileSpecMap[diskUUID] = &longhorn.BackingImageDiskFileSpec{}
			}
			for _, diskUUID := range tc.evictDisks {
				bi.Spec.DiskFileSpecMap[diskUUID] = &longhorn.BackingImageDiskFileSpec{EvictionRequested: true}
			}

			// The node order is shuffled, so repeat to catch a wrong pick.
			for i := 0; i < 50; i++ {
				node, diskName, err := ds.GetReadyNodeDiskForBackingImage(bi, longhorn.DataEngineTypeV1, nil)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
					continue
				}
				require.NoError(t, err)
				assert.Equal(t, tc.wantNode, node.Name)
				assert.NotContains(t, bi.Spec.DiskFileSpecMap, diskName)
			}
		})
	}
}

func TestValidateRecurringJob(t *testing.T) {
	testRJ := func(jobType longhorn.RecurringJobType, labels map[string]string) longhorn.RecurringJobSpec {
		return longhorn.RecurringJobSpec{
			Name:            "test-rj",
			Task:            jobType,
			Cron:            "0 2 * * *",
			Groups:          []string{"test"},
			Labels:          labels,
			RetentionPolicy: longhorn.RecurringJobRetentionPolicyAgeBased,
		}
	}

	tests := []struct {
		name           string
		jobSpec        longhorn.RecurringJobSpec
		expectedErr    bool
		expectedErrStr string
	}{
		{
			name: "invalid job spec",
			jobSpec: longhorn.RecurringJobSpec{
				Name:   "test-rj",
				Task:   "",
				Groups: []string{"test"},
			},
			expectedErr:    true,
			expectedErrStr: "invalid job",
		},
		{
			name: "missing name",
			jobSpec: longhorn.RecurringJobSpec{
				Task: longhorn.RecurringJobTypeSnapshot,
				Cron: "0 2 * * *",
			},
			expectedErr:    true,
			expectedErrStr: "invalid job",
		},
		{
			name: "invalid cron format",
			jobSpec: func() longhorn.RecurringJobSpec {
				s := testRJ(longhorn.RecurringJobTypeSnapshot, nil)
				s.Cron = "not a cron"
				return s
			}(),
			expectedErr:    true,
			expectedErrStr: "invalid cron format",
		},
		{
			name: "job name too long",
			jobSpec: func() longhorn.RecurringJobSpec {
				s := testRJ(longhorn.RecurringJobTypeSnapshot, nil)
				s.Name = strings.Repeat("a", NameMaximumLength+1)
				return s
			}(),
			expectedErr:    true,
			expectedErrStr: "characters or less",
		},
		{
			name:           "invalid task",
			jobSpec:        testRJ("invalid-task", map[string]string{}),
			expectedErr:    true,
			expectedErrStr: "recurring job task invalid-task is not valid",
		},
		{
			name: "unknown retention policy value",
			jobSpec: func() longhorn.RecurringJobSpec {
				s := testRJ(longhorn.RecurringJobTypeSnapshot, nil)
				s.RetentionPolicy = "not-a-policy"
				return s
			}(),
			expectedErr:    true,
			expectedErrStr: "retention policy not-a-policy is not valid",
		},
		{
			name:        "valid snapshot job",
			jobSpec:     testRJ(longhorn.RecurringJobTypeSnapshot, map[string]string{}),
			expectedErr: false,
		},
		{
			name:        "snapshot job with reserved label key is still accepted",
			jobSpec:     testRJ(longhorn.RecurringJobTypeSnapshot, map[string]string{"RecurringJob": "abc"}),
			expectedErr: false,
		},
		{
			name:        "valid snapshot-group job",
			jobSpec:     testRJ(longhorn.RecurringJobTypeSnapshotGroup, map[string]string{"random": "label"}),
			expectedErr: false,
		},
		{
			name:           "snapshot-group job with reserved label key is rejected",
			jobSpec:        testRJ(longhorn.RecurringJobTypeSnapshotGroup, map[string]string{"RecurringJob": "abc"}),
			expectedErr:    true,
			expectedErrStr: "invalid label key: RecurringJob is reserved and cannot be set on 'snapshot-group' recurring jobs",
		},
		{
			name: "snapshot-group job with reserved label among other labels is rejected",
			jobSpec: testRJ(longhorn.RecurringJobTypeSnapshotGroup,
				map[string]string{"env": "prod", types.RecurringJobLabel: "abc"}),
			expectedErr:    true,
			expectedErrStr: "is reserved",
		},
		{
			name: "backup job with reserved label key is still accepted",
			jobSpec: testRJ(longhorn.RecurringJobTypeBackup,
				map[string]string{types.RecurringJobLabel: "abc"}),
			expectedErr: false,
		},
		{
			name: "snapshot-group job with = is rejected",
			jobSpec: testRJ(longhorn.RecurringJobTypeSnapshotGroup,
				map[string]string{types.RecurringJobLabel: "a=bc"}),
			expectedErr:    true,
			expectedErrStr: "labels cannot contain '='",
		},
		{
			name: "any job other than snapshot-group with = is accepted",
			jobSpec: testRJ(longhorn.RecurringJobTypeBackup,
				map[string]string{types.RecurringJobLabel: "a=bc"}),
			expectedErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateRecurringJob(tc.jobSpec)
			if !tc.expectedErr {
				if err != nil {
					t.Fatalf("expected no error, got: %v", err)
				}
				return
			}

			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.expectedErrStr)
			}
			if !strings.Contains(err.Error(), tc.expectedErrStr) {
				t.Fatalf("expected error containing %q, got: %v", tc.expectedErrStr, err)
			}
		})
	}
}

// newIPFamilyGateDataStore returns a data store with one volume in the given
// state. A non-empty family also stores the data plane IP family
// setting with that value.
func newIPFamilyGateDataStore(t *testing.T, volumeState longhorn.VolumeState, family string) *DataStore {
	t.Helper()
	const namespace = "longhorn-system"
	objects := []runtime.Object{
		&longhorn.Volume{ObjectMeta: metav1.ObjectMeta{Name: "volume-1", Namespace: namespace}, Status: longhorn.VolumeStatus{State: volumeState}},
	}
	if family != "" {
		objects = append(objects, &longhorn.Setting{ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameDataPlaneIPFamily), Namespace: namespace}, Value: family})
	}
	lhClient := lhfake.NewClientset(objects...)
	kubeClient := fake.NewSimpleClientset()
	informerFactories := util.NewInformerFactories(namespace, kubeClient, lhClient, 0)
	ds := NewDataStoreForGlobal(namespace, lhClient, kubeClient, apiextensionsfake.NewSimpleClientset(), informerFactories)
	stopCh := make(chan struct{})
	t.Cleanup(func() { close(stopCh) })
	informerFactories.Start(stopCh)
	require.True(t, cache.WaitForCacheSync(stopCh, ds.SettingInformer.HasSynced, ds.VolumeInformer.HasSynced))
	return ds
}

func TestValidateDataPlaneIPFamilyChange(t *testing.T) {
	name := string(types.SettingNameDataPlaneIPFamily)
	for _, tc := range []struct {
		desc        string
		volumeState longhorn.VolumeState
		stored      string
		value       string
		wantError   bool
	}{
		{desc: "missing setting, explicit family, attached", volumeState: longhorn.VolumeStateAttached, value: types.DataPlaneIPFamilyIPv4, wantError: true},
		{desc: "missing setting, explicit family, detached", volumeState: longhorn.VolumeStateDetached, value: types.DataPlaneIPFamilyIPv4},
		{desc: "missing setting, default, attached", volumeState: longhorn.VolumeStateAttached, value: types.DataPlaneIPFamilyDefault},
		{desc: "unchanged explicit family, attached", volumeState: longhorn.VolumeStateAttached, stored: types.DataPlaneIPFamilyIPv6, value: types.DataPlaneIPFamilyIPv6},
		{desc: "explicit to explicit family, attached", volumeState: longhorn.VolumeStateAttached, stored: types.DataPlaneIPFamilyIPv4, value: types.DataPlaneIPFamilyIPv6, wantError: true},
		{desc: "explicit family to default, detaching", volumeState: longhorn.VolumeStateDetaching, stored: types.DataPlaneIPFamilyIPv4, value: types.DataPlaneIPFamilyDefault, wantError: true},
		{desc: "explicit to explicit family, detached", volumeState: longhorn.VolumeStateDetached, stored: types.DataPlaneIPFamilyIPv4, value: types.DataPlaneIPFamilyIPv6},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			ds := newIPFamilyGateDataStore(t, tc.volumeState, tc.stored)
			err := ds.ValidateSetting(name, tc.value)
			if !tc.wantError {
				require.NoError(t, err)
				return
			}
			var invalidState *types.ErrorInvalidState
			require.ErrorAs(t, err, &invalidState)
		})
	}

	ds := newIPFamilyGateDataStore(t, longhorn.VolumeStateDetached, "")
	require.ErrorContains(t, ds.ValidateSetting(name, "IPv6"), "not a valid choice")
}

func TestGetSettingDataPlaneIPFamily(t *testing.T) {
	for _, tc := range []struct {
		desc     string
		stored   string
		expected string
	}{
		{desc: "missing setting gives no family", expected: ""},
		{desc: "ipv4", stored: types.DataPlaneIPFamilyIPv4, expected: types.DataPlaneIPFamilyIPv4},
		{desc: "ipv6", stored: types.DataPlaneIPFamilyIPv6, expected: types.DataPlaneIPFamilyIPv6},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			ds := newIPFamilyGateDataStore(t, longhorn.VolumeStateDetached, tc.stored)
			family, err := ds.GetSettingDataPlaneIPFamily()
			require.NoError(t, err)
			require.Equal(t, tc.expected, family)
		})
	}
}

func TestCanHostV2Target(t *testing.T) {
	nodes := []*corev1.Node{
		{ObjectMeta: metav1.ObjectMeta{Name: "full"}},
		{ObjectMeta: metav1.ObjectMeta{Name: "initiator-only", Labels: map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "v2-disabled", Labels: map[string]string{types.NodeDisableV2DataEngineLabelKey: types.NodeDisableV2DataEngineLabelKeyTrue}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "label-false", Labels: map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: "false"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "label-removed"}},
	}
	factory := informers.NewSharedInformerFactory(fake.NewSimpleClientset(), 0) // nolint: staticcheck
	nodeInformer := factory.Core().V1().Nodes()
	for _, node := range nodes {
		require.NoError(t, nodeInformer.Informer().GetIndexer().Add(node))
	}
	imInformer := lhinformerfactory.NewSharedInformerFactory(lhfake.NewSimpleClientset(), 0).Longhorn().V1beta2().InstanceManagers() // nolint: staticcheck
	for node, initiatorOnly := range map[string]bool{"full": false, "label-removed": true} {
		require.NoError(t, imInformer.Informer().GetIndexer().Add(&longhorn.InstanceManager{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "instance-manager-" + node,
				Labels: types.GetInstanceManagerLabels(node, "", longhorn.InstanceManagerTypeAllInOne, longhorn.DataEngineTypeV2),
			},
			Status: longhorn.InstanceManagerStatus{DataEngineStatus: longhorn.DataEngineStatus{V2: longhorn.V2DataEngineStatus{InitiatorOnly: initiatorOnly}}},
		}))
	}
	ds := &DataStore{kubeNodeLister: nodeInformer.Lister(), instanceManagerLister: imInformer.Lister()}

	for _, tc := range []struct {
		node          string
		canHostTarget bool
		initiatorOnly bool
	}{
		{node: "full", canHostTarget: true},
		{node: "initiator-only", canHostTarget: false, initiatorOnly: true},
		{node: "v2-disabled", canHostTarget: false},
		{node: "label-false", canHostTarget: true},
		{node: "label-removed", canHostTarget: false, initiatorOnly: true},
	} {
		canHost, err := ds.CanHostV2Target(tc.node)
		require.NoError(t, err)
		assert.Equal(t, tc.canHostTarget, canHost, tc.node)

		initiatorOnly, err := ds.IsV2DataEngineInitiatorOnlyForNode(tc.node)
		require.NoError(t, err)
		assert.Equal(t, tc.initiatorOnly, initiatorOnly, tc.node)
	}

	_, err := ds.CanHostV2Target("missing")
	assert.Error(t, err)
}

func TestValidateV2DataEngineEnabledSkipsHugepagesOfInitiatorOnlyNodes(t *testing.T) {
	const (
		testNamespace = "longhorn-system"
		testNodeName  = "test-node"
	)

	for name, tc := range map[string]struct {
		labels      map[string]string
		expectError bool
	}{
		"full node without hugepages":           {expectError: true},
		"initiator-only node without hugepages": {labels: map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}},
	} {
		t.Run(name, func(t *testing.T) {
			lhClient := lhfake.NewSimpleClientset()                    // nolint:staticcheck
			kubeClient := fake.NewSimpleClientset()                    // nolint:staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint:staticcheck
			informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)
			ds := NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

			node := &longhorn.Node{ObjectMeta: metav1.ObjectMeta{Name: testNodeName, Namespace: testNamespace}}
			require.NoError(t, informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node))
			kubeNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: testNodeName, Labels: tc.labels}}
			require.NoError(t, informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer().Add(kubeNode))

			_, err := ds.ValidateV2DataEngineEnabled(true)
			if tc.expectError {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "hugepages-2Mi")
				return
			}
			require.NoError(t, err)
		})
	}
}
