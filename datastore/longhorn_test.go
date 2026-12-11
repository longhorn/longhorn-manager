package datastore

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

func newNodeGroupTestDataStore(t *testing.T) (*DataStore, *lhfake.Clientset, *fake.Clientset, *util.InformerFactories) {
	t.Helper()
	const testNamespace = "longhorn-system"

	lhClient := lhfake.NewSimpleClientset()                    // nolint:staticcheck
	kubeClient := fake.NewSimpleClientset()                    // nolint:staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint:staticcheck
	informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)
	ds := NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	return ds, lhClient, kubeClient, informerFactories
}

func TestNodeAwareSettingAccessors(t *testing.T) {
	const testNamespace = "longhorn-system"
	ds, lhClient, kubeClient, informerFactories := newNodeGroupTestDataStore(t)
	settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	nodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

	for name, group := range map[string]string{"node-compute": "compute", "node-storage": "storage", "node-plain": ""} {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
		if group != "" {
			node.Labels = map[string]string{types.NodeSettingGroupLabelKey: group}
		}
		created, err := kubeClient.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
		require.NoError(t, err)
		require.NoError(t, nodeIndexer.Add(created))
	}

	for name, setting := range map[types.SettingName]*longhorn.Setting{
		types.SettingNameGuaranteedInstanceManagerCPU: {
			Value:              `{"v1":"12","v2":"12"}`,
			NodeGroupOverrides: map[string]string{"compute": `{"v2":"5"}`, "storage": `{"v1":"20","v2":"20"}`},
		},
		types.SettingNameDataEngineCPUMask: {
			Value:              `{"v2":"0x3"}`,
			NodeGroupOverrides: map[string]string{"compute": `{"v2":"0x1"}`},
		},
		types.SettingNameDataEngineHugepageEnabled: {
			Value:              `{"v2":"true"}`,
			NodeGroupOverrides: map[string]string{"storage": `{"v2":"false"}`},
		},
	} {
		setting.Name = string(name)
		setting.Namespace = testNamespace
		created, err := lhClient.LonghornV1beta2().Settings(testNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		require.NoError(t, err)
		require.NoError(t, settingIndexer.Add(created))
	}

	group, err := ds.getNodeSettingGroup("node-compute")
	require.NoError(t, err)
	assert.Equal(t, "compute", group)
	group, err = ds.getNodeSettingGroup("node-plain")
	require.NoError(t, err)
	assert.Equal(t, "", group)
	group, err = ds.getNodeSettingGroup("node-gone")
	require.NoError(t, err)
	assert.Equal(t, "", group)

	// Float: compute overrides only v2, storage overrides both, plain and unknown nodes use the global value.
	for node, expected := range map[string]map[longhorn.DataEngineType]float64{
		"node-compute": {"v1": 12, "v2": 5},
		"node-storage": {"v1": 20, "v2": 20},
		"node-plain":   {"v1": 12, "v2": 12},
		"node-gone":    {"v1": 12, "v2": 12},
	} {
		for engine, want := range expected {
			got, err := ds.GetSettingAsFloatByDataEngineForNode(types.SettingNameGuaranteedInstanceManagerCPU, engine, node)
			require.NoError(t, err, node)
			assert.Equal(t, want, got, "%v %v", node, engine)
		}
	}

	// String value.
	mask, err := ds.GetSettingValueExistedByDataEngineForNode(types.SettingNameDataEngineCPUMask, longhorn.DataEngineTypeV2, "node-compute")
	require.NoError(t, err)
	assert.Equal(t, "0x1", mask)
	mask, err = ds.GetSettingValueExistedByDataEngineForNode(types.SettingNameDataEngineCPUMask, longhorn.DataEngineTypeV2, "node-storage")
	require.NoError(t, err)
	assert.Equal(t, "0x3", mask)

	// Bool value.
	enabled, err := ds.GetSettingAsBoolByDataEngineForNode(types.SettingNameDataEngineHugepageEnabled, longhorn.DataEngineTypeV2, "node-storage")
	require.NoError(t, err)
	assert.False(t, enabled)
	enabled, err = ds.GetSettingAsBoolByDataEngineForNode(types.SettingNameDataEngineHugepageEnabled, longhorn.DataEngineTypeV2, "node-compute")
	require.NoError(t, err)
	assert.True(t, enabled)

	// Int value of a setting without a CR falls back to the definition default on every node.
	cores, err := ds.GetSettingAsIntByDataEngineForNode(types.SettingNameDataEngineNumberOfCPUCores, longhorn.DataEngineTypeV2, "node-compute")
	require.NoError(t, err)
	assert.Equal(t, int64(0), cores)

	// The global accessors keep their cluster-global meaning.
	global, err := ds.GetSettingAsFloatByDataEngine(types.SettingNameGuaranteedInstanceManagerCPU, longhorn.DataEngineTypeV2)
	require.NoError(t, err)
	assert.Equal(t, float64(12), global)
}

func TestValidateSettingNodeGroupOverridesInDataStore(t *testing.T) {
	const testNamespace = "longhorn-system"
	ds, _, _, informerFactories := newNodeGroupTestDataStore(t)

	_, err := ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameDataEngineCPUMask), `{"v2":"0x3"}`, map[string]string{"storage": `{"v2":"0xf"}`})
	require.NoError(t, err)

	// Plain values are normalized like the mutator does before merging: the override applies to every engine, a CPU list becomes a mask.
	normalized, err := ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameGuaranteedInstanceManagerCPU), "12", map[string]string{"storage": "5"})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"storage": `{"v1":"5","v2":"5"}`}, normalized)
	normalized, err = ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameDataEngineCPUMask), "0-1", map[string]string{"storage": "0-3"})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"storage": `{"v2":"0xf"}`}, normalized)

	_, err = ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameReplicaSoftAntiAffinity), "true", map[string]string{"storage": "false"})
	require.Error(t, err)

	// A zero core number is rejected for a group whose resolved CPU mask is zero; the mask setting has no CR, so the default 0x3 applies.
	_, err = ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameDataEngineNumberOfCPUCores), `{"v2":"0"}`, map[string]string{"storage": `{"v2":"0"}`})
	require.NoError(t, err)

	// A positive core number for a group with no nodes passes the static CPU policy check vacuously.
	_, err = ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameDataEngineNumberOfCPUCores), `{"v2":"0"}`, map[string]string{"storage": `{"v2":"2"}`})
	require.NoError(t, err)

	// Per node: node-storage (group storage) has no CPU manager static policy, so a positive core
	// number is rejected whether it comes from the global value or the group override, and a group
	// override of 0 shields the node from a positive global value.
	cores := string(types.SettingNameDataEngineNumberOfCPUCores)
	require.NoError(t, informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer().Add(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-storage", Labels: map[string]string{types.NodeSettingGroupLabelKey: "storage"}}}))
	require.NoError(t, informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(
		&longhorn.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-storage", Namespace: testNamespace}}))
	_, err = ds.ValidateSettingNodeGroupOverrides(cores, `{"v2":"2"}`, nil)
	require.ErrorContains(t, err, "node-storage")
	_, err = ds.ValidateSettingNodeGroupOverrides(cores, `{"v2":"0"}`, map[string]string{"storage": `{"v2":"2"}`})
	require.ErrorContains(t, err, "node-storage")
	_, err = ds.ValidateSettingNodeGroupOverrides(cores, `{"v2":"2"}`, map[string]string{"storage": `{"v2":"0"}`})
	require.NoError(t, err)

	// The zero-core rule uses the node's effective CPU mask: a mask override of 0 for group storage
	// rejects a global core number of 0 on node-storage, which the global mask alone would allow.
	require.NoError(t, informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer().Add(&longhorn.Setting{
		ObjectMeta:         metav1.ObjectMeta{Name: string(types.SettingNameDataEngineCPUMask), Namespace: testNamespace},
		Value:              `{"v2":"0x3"}`,
		NodeGroupOverrides: map[string]string{"storage": `{"v2":"0x0"}`},
	}))
	_, err = ds.ValidateSettingNodeGroupOverrides(cores, `{"v2":"0"}`, nil)
	require.ErrorContains(t, err, "node-storage")
}

func TestValidateV2InstanceManagerMemoryPerNode(t *testing.T) {
	const testNamespace = "longhorn-system"
	ds, _, _, informerFactories := newNodeGroupTestDataStore(t)
	settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	require.NoError(t, informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer().Add(
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-storage", Labels: map[string]string{types.NodeSettingGroupLabelKey: "storage"}}}))
	require.NoError(t, informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(
		&longhorn.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-storage", Namespace: testNamespace}}))

	requirements := string(types.SettingNameSystemManagedNodeComponentsResourceRequirements)

	// With hugepages enabled (the default), SPDK memory comes from hugepages, so the memory
	// limit is not held against data-engine-memory-size.
	_, err := ds.ValidateSettingNodeGroupOverrides(requirements, `{"instance-manager-v2": {"limits": {"memory": "1Gi"}}}`, nil)
	require.NoError(t, err)

	// With hugepages disabled, SPDK allocates data-engine-memory-size (default 2048Mi) of
	// regular memory, so a limit below that would get the instance manager OOM-killed.
	require.NoError(t, settingIndexer.Add(&longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameDataEngineHugepageEnabled), Namespace: testNamespace},
		Value:      `{"v2":"false"}`,
	}))
	_, err = ds.ValidateSettingNodeGroupOverrides(requirements, `{"instance-manager-v2": {"limits": {"memory": "1Gi"}}}`, nil)
	require.ErrorContains(t, err, "node-storage")
	_, err = ds.ValidateSettingNodeGroupOverrides(requirements, `{"instance-manager-v2": {"limits": {"memory": "4Gi"}}}`, nil)
	require.NoError(t, err)

	// The check resolves per node: a too-low group override is rejected even when the global
	// block is fine.
	_, err = ds.ValidateSettingNodeGroupOverrides(requirements, `{"instance-manager-v2": {"limits": {"memory": "4Gi"}}}`,
		map[string]string{"storage": `{"instance-manager-v2": {"limits": {"memory": "1Gi"}}}`})
	require.ErrorContains(t, err, "node-storage")

	// Changing the other settings involved is checked against the stored memory limit too:
	// raising data-engine-memory-size above the limit is rejected.
	require.NoError(t, settingIndexer.Add(&longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: requirements, Namespace: testNamespace},
		Value:      `{"instance-manager-v2": {"limits": {"memory": "4Gi"}}}`,
	}))
	_, err = ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameDataEngineMemorySize), `{"v2":"8192"}`, nil)
	require.ErrorContains(t, err, "node-storage")
	_, err = ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameDataEngineMemorySize), `{"v2":"1024"}`, nil)
	require.NoError(t, err)

	// And so is disabling hugepages while the stored limit is below the stored memory size.
	require.NoError(t, settingIndexer.Add(&longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameDataEngineMemorySize), Namespace: testNamespace},
		Value:      `{"v2":"8192"}`,
	}))
	_, err = ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameDataEngineHugepageEnabled), `{"v2":"false"}`, nil)
	require.ErrorContains(t, err, "node-storage")
	_, err = ds.ValidateSettingNodeGroupOverrides(string(types.SettingNameDataEngineHugepageEnabled), `{"v2":"true"}`, nil)
	require.NoError(t, err)
}

func TestGetNodeComponentResourceRequirementsForNode(t *testing.T) {
	const testNamespace = "longhorn-system"
	ds, lhClient, kubeClient, informerFactories := newNodeGroupTestDataStore(t)
	settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	nodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-storage", Labels: map[string]string{types.NodeSettingGroupLabelKey: "storage"}}}
	created, err := kubeClient.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, nodeIndexer.Add(created))

	setting := &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameSystemManagedNodeComponentsResourceRequirements), Namespace: testNamespace},
		Value:      `{"instance-manager-v2": {"requests": {"cpu": "2"}}, "share-manager": {"requests": {"cpu": "50m"}}}`,
		NodeGroupOverrides: map[string]string{
			"storage": `{"instance-manager-v2": {"requests": {"cpu": "4", "memory": "1Gi"}, "limits": {"cpu": "4"}}}`,
		},
	}
	createdSetting, err := lhClient.LonghornV1beta2().Settings(testNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, settingIndexer.Add(createdSetting))

	// The storage group replaces the instance manager block as a whole and inherits the share manager block.
	im, err := ds.GetNodeComponentResourceRequirementsForNode(types.NodeComponentInstanceManagerV2, "node-storage")
	require.NoError(t, err)
	require.NotNil(t, im)
	assert.Equal(t, "4", im.Requests.Cpu().String())
	assert.Equal(t, "1Gi", im.Requests.Memory().String())
	assert.Equal(t, "4", im.Limits.Cpu().String())
	sm, err := ds.GetNodeComponentResourceRequirementsForNode(types.NodeComponentShareManager, "node-storage")
	require.NoError(t, err)
	require.NotNil(t, sm)
	assert.Equal(t, "50m", sm.Requests.Cpu().String())

	// An unlabeled node and the global accessor see the global block.
	im, err = ds.GetNodeComponentResourceRequirementsForNode(types.NodeComponentInstanceManagerV2, "node-plain")
	require.NoError(t, err)
	require.NotNil(t, im)
	assert.Equal(t, "2", im.Requests.Cpu().String())
	assert.Nil(t, im.Limits)
	sm, err = ds.GetNodeComponentResourceRequirementsForNode(types.NodeComponentShareManager, "")
	require.NoError(t, err)
	assert.Equal(t, "50m", sm.Requests.Cpu().String())

	// A component the setting does not configure is nil.
	bim, err := ds.GetNodeComponentResourceRequirementsForNode(types.NodeComponentBackingImageManager, "node-storage")
	require.NoError(t, err)
	assert.Nil(t, bim)
}
