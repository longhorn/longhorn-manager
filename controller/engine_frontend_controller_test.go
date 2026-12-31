package controller

import (
	"context"
	"errors"
	"strings"

	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func (s *TestSuite) TestShouldExpandEngineFrontend(c *C) {
	ef := &longhorn.EngineFrontend{}
	v := &longhorn.Volume{}
	e := &longhorn.Engine{}

	c.Assert(shouldExpandEngineFrontend(nil, v, e), Equals, false)
	c.Assert(shouldExpandEngineFrontend(ef, nil, e), Equals, false)
	c.Assert(shouldExpandEngineFrontend(ef, v, nil), Equals, false)

	ef.Spec.Size = 0
	v.Status.ExpansionRequired = true
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, false)

	ef.Spec.Size = TestVolumeSize
	v.Status.ExpansionRequired = false
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, false)

	v.Status.ExpansionRequired = true
	e.Status.IsExpanding = true
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, false)

	e.Status.IsExpanding = false
	ef.Status.CurrentSize = TestVolumeSize
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, false)

	ef.Status.CurrentSize = TestVolumeSize - 1
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		"replica-wo": longhorn.ReplicaModeWO,
	}
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, false)

	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		"replica-rw": longhorn.ReplicaModeRW,
	}
	e.Status.RebuildStatus = map[string]*longhorn.RebuildStatus{
		"tcp://10.0.0.1:10000": {
			IsRebuilding: true,
			State:        engineapi.ProcessStateInProgress,
		},
	}
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, false)

	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		"replica-rw": longhorn.ReplicaModeRW,
	}
	e.Status.RebuildStatus = map[string]*longhorn.RebuildStatus{
		"tcp://10.0.0.1:10000": {
			IsRebuilding: false,
			State:        engineapi.ProcessStateComplete,
		},
	}
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, true)

	// The EF already reports the target size, but the engine backend is still
	// smaller, e.g. replicas started at the old size before expansion was accepted.
	ef.Status.CurrentSize = TestVolumeSize
	e.Spec.VolumeSize = TestVolumeSize
	e.Status.CurrentSize = TestVolumeSize / 2
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, true)

	// The engine size is not reported yet.
	e.Status.CurrentSize = 0
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, false)

	e.Status.CurrentSize = TestVolumeSize
	c.Assert(shouldExpandEngineFrontend(ef, v, e), Equals, false)
}

func (s *TestSuite) TestIsEngineFrontendTargetInitialized(c *C) {
	c.Assert(isEngineFrontendTargetInitialized("", 0), Equals, false)
	c.Assert(isEngineFrontendTargetInitialized("10.0.0.1", 0), Equals, false)
	c.Assert(isEngineFrontendTargetInitialized("", 9502), Equals, false)
	c.Assert(isEngineFrontendTargetInitialized("10.0.0.1", 9502), Equals, true)
}

func (s *TestSuite) TestShouldExecuteEngineFrontendSwitchover(c *C) {
	testCases := map[string]struct {
		ef       *longhorn.EngineFrontend
		volume   *longhorn.Volume
		expected bool
	}{
		"nil engine frontend": {
			expected: false,
		},
		"no target change": {
			ef: &longhorn.EngineFrontend{
				Spec: longhorn.EngineFrontendSpec{
					TargetIP:   TestIP1,
					TargetPort: TestPort1,
				},
				Status: longhorn.EngineFrontendStatus{
					TargetIP:   TestIP1,
					TargetPort: TestPort1,
				},
			},
			expected: false,
		},
		"target change without volume switchover intent": {
			ef: &longhorn.EngineFrontend{
				Spec: longhorn.EngineFrontendSpec{
					TargetIP:   TestIP2,
					TargetPort: TestPort1,
				},
				Status: longhorn.EngineFrontendStatus{
					TargetIP:   TestIP1,
					TargetPort: TestPort1,
				},
			},
			volume:   &longhorn.Volume{},
			expected: false,
		},
		"target change without volume object": {
			ef: &longhorn.EngineFrontend{
				Spec: longhorn.EngineFrontendSpec{
					TargetIP:   TestIP2,
					TargetPort: TestPort1,
				},
				Status: longhorn.EngineFrontendStatus{
					TargetIP:   TestIP1,
					TargetPort: TestPort1,
				},
			},
			expected: false,
		},
		"target change with volume switchover intent": {
			ef: &longhorn.EngineFrontend{
				Spec: longhorn.EngineFrontendSpec{
					TargetIP:   TestIP2,
					TargetPort: TestPort1,
				},
				Status: longhorn.EngineFrontendStatus{
					TargetIP:   TestIP1,
					TargetPort: TestPort1,
				},
			},
			volume: &longhorn.Volume{
				Status: longhorn.VolumeStatus{
					SwitchoverState: longhorn.VolumeSwitchoverStateSwitchingOver,
				},
			},
			expected: true,
		},
		"in progress switchover stops when volume is nil": {
			ef: &longhorn.EngineFrontend{
				Spec: longhorn.EngineFrontendSpec{
					TargetIP:   TestIP2,
					TargetPort: TestPort1,
				},
				Status: longhorn.EngineFrontendStatus{
					TargetIP:        TestIP1,
					TargetPort:      TestPort1,
					SwitchoverPhase: longhorn.EngineFrontendSwitchoverPhasePreparing,
				},
			},
			expected: false,
		},
		"in progress switchover continues with active volume switchover state": {
			ef: &longhorn.EngineFrontend{
				Spec: longhorn.EngineFrontendSpec{
					TargetIP:   TestIP2,
					TargetPort: TestPort1,
				},
				Status: longhorn.EngineFrontendStatus{
					TargetIP:        TestIP1,
					TargetPort:      TestPort1,
					SwitchoverPhase: longhorn.EngineFrontendSwitchoverPhasePreparing,
				},
			},
			volume: &longhorn.Volume{
				Status: longhorn.VolumeStatus{
					SwitchoverState: longhorn.VolumeSwitchoverStateSwitchingOver,
				},
			},
			expected: true,
		},
		"stale switchover phase cleared when volume SwitchoverState is empty": {
			ef: &longhorn.EngineFrontend{
				Spec: longhorn.EngineFrontendSpec{
					TargetIP:   TestIP2,
					TargetPort: TestPort1,
				},
				Status: longhorn.EngineFrontendStatus{
					TargetIP:        TestIP1,
					TargetPort:      TestPort1,
					SwitchoverPhase: longhorn.EngineFrontendSwitchoverPhaseSwitching,
				},
			},
			volume: &longhorn.Volume{
				Status: longhorn.VolumeStatus{
					SwitchoverState: longhorn.VolumeSwitchoverStateEmpty,
				},
			},
			expected: false,
		},
	}

	for name, tc := range testCases {
		c.Assert(shouldExecuteEngineFrontendSwitchover(tc.ef, tc.volume), Equals, tc.expected, Commentf("case=%s", name))
	}
}

func (s *TestSuite) TestIsEngineFrontendEndpointRequired(c *C) {
	c.Assert(isEngineFrontendEndpointRequired(nil), Equals, false)

	ef := &longhorn.EngineFrontend{}
	ef.Spec.Frontend = longhorn.VolumeFrontendBlockDev
	c.Assert(isEngineFrontendEndpointRequired(ef), Equals, true)

	ef.Spec.DisableFrontend = true
	c.Assert(isEngineFrontendEndpointRequired(ef), Equals, false)

	ef.Spec.DisableFrontend = false
	ef.Spec.Frontend = longhorn.VolumeFrontendEmpty
	c.Assert(isEngineFrontendEndpointRequired(ef), Equals, false)
}

func (s *TestSuite) TestShouldDeleteStaleRunningEngineFrontend(c *C) {
	testCases := map[string]struct {
		ef       *longhorn.EngineFrontend
		im       *longhorn.InstanceManager
		expected bool
	}{
		"nil engine frontend": {
			im:       &longhorn.InstanceManager{},
			expected: false,
		},
		"nil instance manager": {
			ef: &longhorn.EngineFrontend{
				ObjectMeta: metav1.ObjectMeta{Name: "ef-1"},
			},
			expected: false,
		},
		"delete stale running empty frontend instance": {
			ef: &longhorn.EngineFrontend{
				ObjectMeta: metav1.ObjectMeta{Name: "ef-1"},
				Spec: longhorn.EngineFrontendSpec{
					InstanceSpec: longhorn.InstanceSpec{
						DesireState: longhorn.InstanceStateRunning,
					},
					Frontend: longhorn.VolumeFrontendBlockDev,
				},
				Status: longhorn.EngineFrontendStatus{
					InstanceStatus: longhorn.InstanceStatus{
						CurrentState: longhorn.InstanceStateRunning,
					},
				},
			},
			im: &longhorn.InstanceManager{
				Status: longhorn.InstanceManagerStatus{
					InstanceEngineFrontends: map[string]longhorn.InstanceProcess{
						"ef-1": {
							Status: longhorn.InstanceProcessStatus{
								State:    longhorn.InstanceStateRunning,
								Frontend: "",
							},
						},
					},
				},
			},
			expected: true,
		},
		"keep running instance when IM reports frontend": {
			ef: &longhorn.EngineFrontend{
				ObjectMeta: metav1.ObjectMeta{Name: "ef-1"},
			},
			im: &longhorn.InstanceManager{
				Status: longhorn.InstanceManagerStatus{
					InstanceEngineFrontends: map[string]longhorn.InstanceProcess{
						"ef-1": {
							Status: longhorn.InstanceProcessStatus{
								State:    longhorn.InstanceStateRunning,
								Frontend: string(longhorn.VolumeFrontendBlockDev),
							},
						},
					},
				},
			},
			expected: false,
		},
		"keep instance when frontend process does not exist": {
			ef: &longhorn.EngineFrontend{
				ObjectMeta: metav1.ObjectMeta{Name: "ef-1"},
			},
			im: &longhorn.InstanceManager{
				Status: longhorn.InstanceManagerStatus{
					InstanceEngineFrontends: map[string]longhorn.InstanceProcess{},
				},
			},
			expected: false,
		},
		"keep non-running IM instance": {
			ef: &longhorn.EngineFrontend{
				ObjectMeta: metav1.ObjectMeta{Name: "ef-1"},
			},
			im: &longhorn.InstanceManager{
				Status: longhorn.InstanceManagerStatus{
					InstanceEngineFrontends: map[string]longhorn.InstanceProcess{
						"ef-1": {
							Status: longhorn.InstanceProcessStatus{
								State:    longhorn.InstanceStateStarting,
								Frontend: "",
							},
						},
					},
				},
			},
			expected: false,
		},
	}

	for name, tc := range testCases {
		c.Assert(shouldDeleteStaleRunningEngineFrontend(tc.ef, tc.im), Equals, tc.expected, Commentf("case=%s", name))
	}
}

func (s *TestSuite) TestSyncEngineFrontendPathStatus(c *C) {
	ef := &longhorn.EngineFrontend{}
	instance := &longhorn.InstanceProcess{
		Status: longhorn.InstanceProcessStatus{
			ActivePath:      "10.0.0.2:9502",
			PreferredPath:   "10.0.0.1:9502",
			TargetPortStart: 9502,
			Paths: []longhorn.EngineFrontendNvmeTCPPath{
				{
					TargetIP:   "10.0.0.1",
					TargetPort: 9502,
					EngineName: "engine-a",
					ANAState:   "non-optimized",
				},
				{
					TargetIP:   "10.0.0.2",
					TargetPort: 9502,
					EngineName: "engine-b",
					ANAState:   "optimized",
				},
			},
		},
	}

	syncEngineFrontendPathStatus(ef, instance)

	c.Assert(ef.Status.ActivePath, Equals, "10.0.0.2:9502")
	c.Assert(ef.Status.PreferredPath, Equals, "10.0.0.1:9502")
	c.Assert(ef.Status.TargetIP, Equals, "10.0.0.2")
	c.Assert(ef.Status.TargetPort, Equals, 9502)
	c.Assert(len(ef.Status.Paths), Equals, 2)
	c.Assert(ef.Status.Paths[1].ANAState, Equals, "optimized")

	instance.Status.Paths[1].TargetIP = "mutated"
	c.Assert(ef.Status.Paths[1].TargetIP, Equals, "10.0.0.2")
}

func (s *TestSuite) TestGetEngineFrontendTargetFromPaths(c *C) {
	newPaths := func(targets ...string) []longhorn.EngineFrontendNvmeTCPPath {
		paths := make([]longhorn.EngineFrontendNvmeTCPPath, 0, len(targets))
		for _, targetIP := range targets {
			paths = append(paths, longhorn.EngineFrontendNvmeTCPPath{TargetIP: targetIP, TargetPort: 20006})
		}
		return paths
	}

	testCases := map[string]struct {
		activePath string
		targetPort int32
		paths      []longhorn.EngineFrontendNvmeTCPPath

		expectedIP   string
		expectedPort int
		expectedOK   bool
	}{
		"ipv4 active path among paths sharing a port": {
			activePath:   "10.0.0.5:20006",
			targetPort:   20006,
			paths:        newPaths("10.0.0.4", "10.0.0.5"),
			expectedIP:   "10.0.0.5",
			expectedPort: 20006,
			expectedOK:   true,
		},
		"ipv6 active path among paths sharing a port": {
			activePath:   "[fd00::5]:20006",
			targetPort:   20006,
			paths:        newPaths("fd00::4", "fd00::5"),
			expectedIP:   "fd00::5",
			expectedPort: 20006,
			expectedOK:   true,
		},
		"empty active path does not match an incomplete path": {
			activePath:   "",
			targetPort:   20006,
			paths:        newPaths("", "fd00::5"),
			expectedIP:   "fd00::5",
			expectedPort: 20006,
			expectedOK:   true,
		},
		"no match": {
			activePath: "[fd00::6]:20007",
			targetPort: 20007,
			paths:      newPaths("fd00::4", "fd00::5"),
		},
	}

	for name, tc := range testCases {
		comment := Commentf("case=%s", name)
		targetIP, targetPort, ok := getEngineFrontendTargetFromPaths(tc.activePath, tc.targetPort, tc.paths)
		c.Assert(ok, Equals, tc.expectedOK, comment)
		c.Assert(targetIP, Equals, tc.expectedIP, comment)
		c.Assert(targetPort, Equals, tc.expectedPort, comment)
	}
}

func newTestEngineFrontendController(
	lhClient *lhfake.Clientset,
	kubeClient *fake.Clientset,
	extensionsClient *apiextensionsfake.Clientset,
	informerFactories *util.InformerFactories,
	controllerID string,
) (*EngineFrontendController, error) {
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	efc, err := NewEngineFrontendController(
		logrus.StandardLogger(),
		ds,
		scheme.Scheme,
		kubeClient,
		TestNamespace,
		controllerID,
		util.NewAtomicCounter(),
		NewSnapshotConcurrentLimiter(),
	)
	if err != nil {
		return nil, err
	}

	efc.eventRecorder = record.NewFakeRecorder(100)
	for index := range efc.cacheSyncs {
		efc.cacheSyncs[index] = alwaysReady
	}

	return efc, nil
}

func (s *TestSuite) TestSyncEngineFrontendInitializesIncompleteTargetStatus(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)

	efc, err := newTestEngineFrontendController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	efIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer()
	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
	podIndexer := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	defaultEngineImageSetting := newSetting(string(types.SettingNameDefaultEngineImage), TestEngineImage)
	v2DataEngineSetting := newSetting(string(types.SettingNameV2DataEngine), "true")
	for _, setting := range []*longhorn.Setting{defaultEngineImageSetting, v2DataEngineSetting} {
		createdSetting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(settingIndexer.Add(createdSetting), IsNil)
	}

	volume := newVolume(TestVolumeName, 1)
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Status.CurrentImage = TestEngineImage
	createdVolume, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(volumeIndexer.Add(createdVolume), IsNil)

	kubeNode := newKubernetesNode(TestOwnerID1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	createdKubeNode, err := kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(kubeNodeIndexer.Add(createdKubeNode), IsNil)

	imPod := newPod(&corev1.PodStatus{Phase: corev1.PodRunning, PodIP: TestIP1}, TestInstanceManagerName, TestNamespace, TestOwnerID1)
	createdPod, err := kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), imPod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(podIndexer.Add(createdPod), IsNil)

	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-engine-frontend",
			Namespace: TestNamespace,
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName:  volume.Name,
				VolumeSize:  volume.Spec.Size,
				NodeID:      TestOwnerID1,
				Image:       TestEngineImage,
				DesireState: longhorn.InstanceStateRunning,
				DataEngine:  longhorn.DataEngineTypeV2,
			},
			EngineName: "test-engine",
			TargetIP:   TestIP2,
			TargetPort: TestPort1,
		},
		Status: longhorn.EngineFrontendStatus{
			InstanceStatus: longhorn.InstanceStatus{
				OwnerID:             TestOwnerID1,
				InstanceManagerName: TestInstanceManagerName,
				CurrentState:        longhorn.InstanceStateSuspended,
				Started:             true,
			},
			TargetIP:    TestIP2,
			TargetPort:  0,
			Endpoint:    "/dev/longhorn/" + volume.Name,
			CurrentSize: volume.Spec.Size,
		},
	}

	instanceManager := newInstanceManager(
		TestInstanceManagerName,
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1,
		TestOwnerID1,
		TestIP1,
		nil,
		map[string]longhorn.InstanceProcess{
			ef.Name: {
				Spec: longhorn.InstanceProcessSpec{
					Name:       ef.Name,
					DataEngine: longhorn.DataEngineTypeV2,
				},
				Status: longhorn.InstanceProcessStatus{
					State:     longhorn.InstanceStateSuspended,
					PortStart: int32(TestPort1),
					UUID:      "test-uuid",
				},
			},
		},
		nil,
		longhorn.DataEngineTypeV2,
		TestInstanceManagerImage,
		false,
	)
	createdIM, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), instanceManager, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imIndexer.Add(createdIM), IsNil)

	createdEF, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Create(context.TODO(), ef, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(efIndexer.Add(createdEF), IsNil)

	// The frontend was being monitored before it was suspended.
	efc.engineFrontendMonitorMap[ef.Name] = make(chan struct{})

	err = efc.syncEngineFrontend(TestNamespace + "/" + ef.Name)
	c.Assert(err, IsNil)

	updatedEF, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Get(context.TODO(), ef.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updatedEF.Status.TargetIP, Equals, ef.Spec.TargetIP)
	c.Assert(updatedEF.Status.TargetPort, Equals, ef.Spec.TargetPort)
	c.Assert(updatedEF.Status.CurrentState, Equals, longhorn.InstanceStateSuspended)
	c.Assert(updatedEF.Status.Endpoint, Equals, ef.Status.Endpoint)
	c.Assert(updatedEF.Status.CurrentSize, Equals, volume.Spec.Size)
	_, exists := efc.engineFrontendMonitorMap[ef.Name]
	c.Assert(exists, Equals, true)
}

func (s *TestSuite) TestSyncEngineFrontendKeepsStatusWhileRecovering(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)

	efc, err := newTestEngineFrontendController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	efIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer()
	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
	podIndexer := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	defaultEngineImageSetting := newSetting(string(types.SettingNameDefaultEngineImage), TestEngineImage)
	v2DataEngineSetting := newSetting(string(types.SettingNameV2DataEngine), "true")
	for _, setting := range []*longhorn.Setting{defaultEngineImageSetting, v2DataEngineSetting} {
		createdSetting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(settingIndexer.Add(createdSetting), IsNil)
	}

	volume := newVolume(TestVolumeName, 1)
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Status.CurrentImage = TestEngineImage
	createdVolume, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(volumeIndexer.Add(createdVolume), IsNil)

	kubeNode := newKubernetesNode(TestOwnerID1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	createdKubeNode, err := kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(kubeNodeIndexer.Add(createdKubeNode), IsNil)

	imPod := newPod(&corev1.PodStatus{Phase: corev1.PodRunning, PodIP: TestIP1}, TestInstanceManagerName, TestNamespace, TestOwnerID1)
	createdPod, err := kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), imPod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(podIndexer.Add(createdPod), IsNil)

	// The status still targets the old engine on TestIP2, and the volume
	// controller has already pointed the spec to the migration engine on
	// TestIP1.
	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-engine-frontend",
			Namespace: TestNamespace,
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName:  volume.Name,
				VolumeSize:  volume.Spec.Size,
				NodeID:      TestOwnerID1,
				Image:       TestEngineImage,
				DesireState: longhorn.InstanceStateRunning,
				DataEngine:  longhorn.DataEngineTypeV2,
			},
			EngineName: "test-migration-engine",
			TargetIP:   TestIP1,
			TargetPort: TestPort1,
		},
		Status: longhorn.EngineFrontendStatus{
			InstanceStatus: longhorn.InstanceStatus{
				OwnerID:             TestOwnerID1,
				InstanceManagerName: TestInstanceManagerName,
				CurrentState:        longhorn.InstanceStateRunning,
				Started:             true,
			},
			TargetIP:    TestIP2,
			TargetPort:  TestPort1,
			Endpoint:    "/dev/longhorn/" + volume.Name,
			CurrentSize: volume.Spec.Size,
		},
	}

	// The restarted instance manager has not recovered the frontend yet.
	instanceManager := newInstanceManager(
		TestInstanceManagerName,
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1,
		TestOwnerID1,
		TestIP1,
		nil,
		map[string]longhorn.InstanceProcess{
			ef.Name: {
				Spec: longhorn.InstanceProcessSpec{
					Name:       ef.Name,
					DataEngine: longhorn.DataEngineTypeV2,
				},
				Status: longhorn.InstanceProcessStatus{
					Type:      longhorn.InstanceTypeEngineFrontend,
					State:     longhorn.InstanceStatePending,
					PortStart: int32(TestPort1),
					UUID:      "test-uuid",
				},
			},
		},
		nil,
		longhorn.DataEngineTypeV2,
		TestInstanceManagerImage,
		false,
	)
	createdIM, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), instanceManager, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imIndexer.Add(createdIM), IsNil)

	createdEF, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Create(context.TODO(), ef, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(efIndexer.Add(createdEF), IsNil)

	// The frontend was being monitored before the instance manager restarted.
	efc.engineFrontendMonitorMap[ef.Name] = make(chan struct{})

	err = efc.syncEngineFrontend(TestNamespace + "/" + ef.Name)
	c.Assert(err, IsNil)

	// A cleared status target would be filled from the spec in the next sync,
	// as if the switchover to the migration engine had completed.
	updatedEF, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Get(context.TODO(), ef.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updatedEF.Status.CurrentState, Equals, longhorn.InstanceStateStarting)
	c.Assert(updatedEF.Status.TargetIP, Equals, ef.Status.TargetIP)
	c.Assert(updatedEF.Status.TargetPort, Equals, ef.Status.TargetPort)
	c.Assert(updatedEF.Status.Endpoint, Equals, ef.Status.Endpoint)
	c.Assert(updatedEF.Status.CurrentSize, Equals, volume.Spec.Size)
	stopCh, exists := efc.engineFrontendMonitorMap[ef.Name]
	c.Assert(exists, Equals, true)
	select {
	case <-stopCh:
		c.Fatal("monitor of the recovering engine frontend was stopped")
	default:
	}
}

func (s *TestSuite) TestSyncEngineFrontendDeletesStaleRunningInstance(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)

	efc, err := newTestEngineFrontendController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	fakeRecorder := record.NewFakeRecorder(10)
	efc.eventRecorder = fakeRecorder

	deleted := false
	efc.deleteInstanceHandler = func(obj interface{}) error {
		ef, ok := obj.(*longhorn.EngineFrontend)
		c.Assert(ok, Equals, true)
		c.Assert(ef.Name, Equals, "stale-engine-frontend")
		deleted = true
		return nil
	}

	settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	efIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer()
	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
	podIndexer := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	defaultEngineImageSetting := newSetting(string(types.SettingNameDefaultEngineImage), TestEngineImage)
	v2DataEngineSetting := newSetting(string(types.SettingNameV2DataEngine), "true")
	for _, setting := range []*longhorn.Setting{defaultEngineImageSetting, v2DataEngineSetting} {
		createdSetting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(settingIndexer.Add(createdSetting), IsNil)
	}

	volume := newVolume(TestVolumeName, 1)
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Spec.Frontend = longhorn.VolumeFrontendBlockDev
	volume.Status.CurrentImage = TestEngineImage
	createdVolume, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(volumeIndexer.Add(createdVolume), IsNil)

	kubeNode := newKubernetesNode(TestOwnerID1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	createdKubeNode, err := kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(kubeNodeIndexer.Add(createdKubeNode), IsNil)

	imPod := newPod(&corev1.PodStatus{Phase: corev1.PodRunning, PodIP: TestIP1}, TestInstanceManagerName, TestNamespace, TestOwnerID1)
	createdPod, err := kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), imPod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(podIndexer.Add(createdPod), IsNil)

	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "stale-engine-frontend",
			Namespace: TestNamespace,
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName:  volume.Name,
				VolumeSize:  volume.Spec.Size,
				NodeID:      TestOwnerID1,
				Image:       TestEngineImage,
				DesireState: longhorn.InstanceStateRunning,
				DataEngine:  longhorn.DataEngineTypeV2,
			},
			Frontend:   longhorn.VolumeFrontendBlockDev,
			EngineName: "test-engine",
			TargetIP:   TestIP2,
			TargetPort: TestPort1,
		},
		Status: longhorn.EngineFrontendStatus{
			InstanceStatus: longhorn.InstanceStatus{
				OwnerID:             TestOwnerID1,
				InstanceManagerName: TestInstanceManagerName,
				CurrentState:        longhorn.InstanceStateRunning,
				Started:             true,
			},
		},
	}

	instanceManager := newInstanceManager(
		TestInstanceManagerName,
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1,
		TestOwnerID1,
		TestIP1,
		nil,
		map[string]longhorn.InstanceProcess{
			ef.Name: {
				Spec: longhorn.InstanceProcessSpec{
					Name:       ef.Name,
					DataEngine: longhorn.DataEngineTypeV2,
				},
				Status: longhorn.InstanceProcessStatus{
					State:    longhorn.InstanceStateRunning,
					Frontend: "",
					UUID:     "test-uuid",
				},
			},
		},
		nil,
		longhorn.DataEngineTypeV2,
		TestInstanceManagerImage,
		false,
	)
	createdIM, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), instanceManager, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imIndexer.Add(createdIM), IsNil)

	createdEF, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Create(context.TODO(), ef, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(efIndexer.Add(createdEF), IsNil)

	err = efc.syncEngineFrontend(TestNamespace + "/" + ef.Name)
	c.Assert(err, IsNil)
	c.Assert(deleted, Equals, true)

	select {
	case event := <-fakeRecorder.Events:
		c.Assert(strings.Contains(event, corev1.EventTypeWarning), Equals, true)
		c.Assert(strings.Contains(event, constant.EventReasonStaleInstance), Equals, true)
		c.Assert(strings.Contains(event, "Deleting stale instance"), Equals, true)
	default:
		c.Fatal("expected stale instance event to be recorded")
	}
}

func (s *TestSuite) TestGetReplicaRebuildCandidate(c *C) {
	ec := &EngineController{baseController: &baseController{logger: logrus.NewEntry(logrus.StandardLogger())}}

	engine := &longhorn.Engine{}
	engine.Spec.VolumeName = TestVolumeName
	engine.Status.CurrentReplicaAddressMap = map[string]string{
		"replica-1": "10.0.0.1:10000",
	}

	replicaName, addr, needRebuild := ec.getReplicaRebuildCandidate(engine)
	c.Assert(needRebuild, Equals, true)
	c.Assert(replicaName, Equals, "replica-1")
	c.Assert(addr, Equals, "10.0.0.1:10000")

	engine.Status.CurrentReplicaAddressMap["replica-2"] = "10.0.0.2:10000"
	engine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		"replica-1": longhorn.ReplicaModeRW,
		"replica-2": longhorn.ReplicaModeWO,
	}
	replicaName, addr, needRebuild = ec.getReplicaRebuildCandidate(engine)
	c.Assert(needRebuild, Equals, false)
	c.Assert(replicaName, Equals, "")
	c.Assert(addr, Equals, "")
}

type fakeEngineFrontendSwitchoverClient struct {
	callOrder       []string
	switchErr       error
	switchCallCount int

	switchDataEngine    longhorn.DataEngineType
	switchName          string
	switchTargetAddress string
	switchEngineName    string
}

func (f *fakeEngineFrontendSwitchoverClient) EngineFrontendSwitchOverTarget(dataEngine longhorn.DataEngineType, name, targetAddress, engineName, switchoverPhase string) error {
	f.callOrder = append(f.callOrder, "switch")
	f.switchCallCount++
	f.switchDataEngine = dataEngine
	f.switchName = name
	f.switchTargetAddress = targetAddress
	f.switchEngineName = engineName
	return f.switchErr
}

func (s *TestSuite) TestSwitchEngineFrontendTarget(c *C) {
	targetAddress := "tcp://10.0.0.1:10000"

	testCases := []struct {
		name                 string
		switchErr            error
		expectedFailureType  switchoverFailureType
		expectedErrorPattern string
		expectedCallOrder    []string
		expectedSwitchCalls  int
	}{
		{
			name:                "success",
			expectedFailureType: switchoverFailureType(""),
			expectedCallOrder:   []string{"switch"},
			expectedSwitchCalls: 1,
		},
		{
			name:                 "switch failure",
			switchErr:            errors.New("switch failed"),
			expectedFailureType:  switchoverFailureSwitch,
			expectedErrorPattern: ".*failed to switch over target for engine frontend ef-1.*",
			expectedCallOrder:    []string{"switch"},
			expectedSwitchCalls:  1,
		},
	}

	for _, tc := range testCases {
		ef := &longhorn.EngineFrontend{}
		ef.Name = "ef-1"
		ef.Spec.DataEngine = longhorn.DataEngineTypeV2

		client := &fakeEngineFrontendSwitchoverClient{
			switchErr: tc.switchErr,
		}

		failureType, err := switchEngineFrontendTarget(client, ef, targetAddress, "")
		caseInfo := Commentf("case=%s", tc.name)

		if tc.expectedErrorPattern == "" {
			c.Assert(err, IsNil, caseInfo)
		} else {
			c.Assert(err, NotNil, caseInfo)
			c.Assert(err.Error(), Matches, tc.expectedErrorPattern, caseInfo)
		}

		c.Assert(failureType, Equals, tc.expectedFailureType, caseInfo)
		c.Assert(client.callOrder, DeepEquals, tc.expectedCallOrder, caseInfo)
		c.Assert(client.switchCallCount, Equals, tc.expectedSwitchCalls, caseInfo)

		if tc.expectedSwitchCalls > 0 {
			c.Assert(client.switchDataEngine, Equals, longhorn.DataEngineTypeV2, caseInfo)
			c.Assert(client.switchName, Equals, "ef-1", caseInfo)
			c.Assert(client.switchTargetAddress, Equals, targetAddress, caseInfo)
			c.Assert(client.switchEngineName, Equals, "", caseInfo)
		}
	}
}

func (s *TestSuite) TestGetEngineFrontendSwitchoverFailureEventMessage(c *C) {
	targetAddress := "10.1.2.3:9502"
	baseErr := errors.New("rpc failed")

	testCases := []struct {
		name            string
		failureType     switchoverFailureType
		expectedPattern string
	}{
		{
			name:            "default switch failure message",
			failureType:     switchoverFailureSwitch,
			expectedPattern: ".*Failed to switch over target to 10\\.1\\.2\\.3:9502: rpc failed.*",
		},
	}

	for _, tc := range testCases {
		msg := getEngineFrontendSwitchoverFailureEventMessage(tc.failureType, targetAddress, baseErr)
		c.Assert(msg, Matches, tc.expectedPattern, Commentf("case=%s", tc.name))
	}
}

func (s *TestSuite) TestRecordEngineFrontendSwitchoverFailureEvent(c *C) {
	ef := &longhorn.EngineFrontend{}
	ef.Name = "ef-1"
	targetAddress := "10.1.2.3:9502"
	baseErr := errors.New("rpc failed")

	testCases := []struct {
		name            string
		failureType     switchoverFailureType
		expectedMessage string
	}{
		{
			name:            "default switch failure event",
			failureType:     switchoverFailureSwitch,
			expectedMessage: "Failed to switch over target to 10.1.2.3:9502: rpc failed",
		},
	}

	for _, tc := range testCases {
		fakeRecorder := record.NewFakeRecorder(5)
		recordEngineFrontendSwitchoverFailureEvent(fakeRecorder, ef, tc.failureType, targetAddress, baseErr)

		select {
		case event := <-fakeRecorder.Events:
			caseInfo := Commentf("case=%s event=%s", tc.name, event)
			c.Assert(strings.Contains(event, corev1.EventTypeWarning), Equals, true, caseInfo)
			c.Assert(strings.Contains(event, constant.EventReasonFailedSwitchover), Equals, true, caseInfo)
			c.Assert(strings.Contains(event, tc.expectedMessage), Equals, true, caseInfo)
		default:
			c.Fatalf("case=%s expected one recorded event", tc.name)
		}
	}
}

func (s *TestSuite) TestSyncEngineFrontendKeepsTargetStatusWhileAwaitingInitiatorOnlyInstanceManager(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)

	efc, err := newTestEngineFrontendController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()
	for _, setting := range []*longhorn.Setting{
		newSetting(string(types.SettingNameDefaultEngineImage), TestEngineImage),
		newSetting(string(types.SettingNameV2DataEngine), "true"),
	} {
		created, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(lhInformers.Settings().Informer().GetIndexer().Add(created), IsNil)
	}
	c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(newNode(TestOwnerID1, TestNamespace, true, longhorn.ConditionStatusTrue, "")), IsNil)

	volume := newVolume(TestVolumeName, 1)
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Status.CurrentImage = TestEngineImage
	volume.Status.SwitchoverState = longhorn.VolumeSwitchoverStateSwitchingOver
	createdVolume, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(lhInformers.Volumes().Informer().GetIndexer().Add(createdVolume), IsNil)

	kubeNode := newKubernetesNode(TestOwnerID1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	createdKubeNode, err := kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer().Add(createdKubeNode), IsNil)

	im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateError, TestOwnerID1, TestOwnerID1, TestIP1,
		nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	im.Spec.DataEngineSpec.V2.InitiatorOnly = true
	im.Status.DataEngineStatus.V2.InitiatorOnly = true
	createdIM, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(lhInformers.InstanceManagers().Informer().GetIndexer().Add(createdIM), IsNil)

	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{Name: "test-engine-frontend", Namespace: TestNamespace},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName:  volume.Name,
				VolumeSize:  volume.Spec.Size,
				NodeID:      TestOwnerID1,
				Image:       TestEngineImage,
				DesireState: longhorn.InstanceStateRunning,
				DataEngine:  longhorn.DataEngineTypeV2,
			},
			EngineName: "test-engine-2",
			TargetIP:   TestIP2,
			TargetPort: TestPort1,
		},
		Status: longhorn.EngineFrontendStatus{
			InstanceStatus: longhorn.InstanceStatus{
				OwnerID:             TestOwnerID1,
				InstanceManagerName: TestInstanceManagerName,
				CurrentState:        longhorn.InstanceStateRunning,
				Started:             true,
			},
			TargetIP:        TestIP1,
			TargetPort:      TestPort1,
			SwitchoverPhase: longhorn.EngineFrontendSwitchoverPhasePreparing,
			Endpoint:        "/dev/longhorn/" + volume.Name,
			CurrentSize:     volume.Spec.Size,
		},
	}
	createdEF, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Create(context.TODO(), ef, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	efIndexer := lhInformers.EngineFrontends().Informer().GetIndexer()
	c.Assert(efIndexer.Add(createdEF), IsNil)
	efc.engineFrontendMonitorMap[ef.Name] = make(chan struct{})

	for i := 0; i < 2; i++ {
		_ = efc.syncEngineFrontend(TestNamespace + "/" + ef.Name)
		got, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Get(context.TODO(), ef.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(efIndexer.Update(got), IsNil)
	}
	got, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Get(context.TODO(), ef.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(got.Status.TargetIP, Equals, TestIP1)
	c.Assert(got.Status.SwitchoverPhase, Equals, longhorn.EngineFrontendSwitchoverPhasePreparing)
	c.Assert(got.Status.Endpoint, Equals, "/dev/longhorn/"+volume.Name)
}
