package controller

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	. "gopkg.in/check.v1"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stesting "k8s.io/client-go/testing"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

type InstanceManagerTestCase struct {
	controllerID string
	nodeDown     bool
	nodeID       string

	currentPodStatus *corev1.PodStatus
	currentOwnerID   string
	currentState     longhorn.InstanceManagerState
	currentEngines   map[string]longhorn.InstanceProcess
	currentReplicas  map[string]longhorn.InstanceProcess

	expectedPodCount int
	expectedStatus   longhorn.InstanceManagerStatus
}

func (s *TestSuite) TestGetLivenessProbeCommand(c *C) {
	testCases := map[string]struct {
		dataEngine    longhorn.DataEngineType
		initiatorOnly bool
		timeout       int64
		expected      string
	}{
		"v1 uses the default instance-manager liveness probe script with timeout": {
			dataEngine: longhorn.DataEngineTypeV1,
			timeout:    1,
			expected:   livenessProbeScript + " --timeout 1",
		},
		"v1 with non-zero timeout": {
			dataEngine: longhorn.DataEngineTypeV1,
			timeout:    10,
			expected:   livenessProbeScript + " --timeout 10",
		},
		"v2 appends the data-engine flag for the shared liveness probe script with timeout": {
			dataEngine: longhorn.DataEngineTypeV2,
			timeout:    1,
			expected:   livenessProbeScript + " --timeout 1 --data-engine v2",
		},
		"v2 with non-zero timeout": {
			dataEngine: longhorn.DataEngineTypeV2,
			timeout:    15,
			expected:   livenessProbeScript + " --timeout 15 --data-engine v2",
		},
		"v2 initiator-only skips the spdk_tgt check": {
			dataEngine:    longhorn.DataEngineTypeV2,
			initiatorOnly: true,
			timeout:       15,
			expected:      livenessProbeScript + " --timeout 15 --data-engine v2 --initiator-only",
		},
	}

	for name, tc := range testCases {
		c.Assert(getLivenessProbeCommand(tc.dataEngine, tc.initiatorOnly, tc.timeout), Equals, tc.expected, Commentf("test case: %s", name))
	}
}

func newTolerationSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNameTaintToleration),
		},
		Value: "",
	}
}

func newSystemManagedComponentsNodeSelectorSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNameSystemManagedComponentsNodeSelector),
		},
		Value: "",
	}
}

func newGuaranteedInstanceManagerCPUSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNameGuaranteedInstanceManagerCPU),
		},
		Value: "{\"v1\":\"12\",\"v2\":\"12\"}",
	}
}

func newPriorityClassSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNamePriorityClass),
		},
		Value: "",
	}
}

func newStorageNetworkSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNameStorageNetwork),
		},
		Value: "",
	}
}

func newV1DataEngineSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNameV1DataEngine),
		},
		Value: "true",
	}
}

func newV2DataEngineSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNameV2DataEngine),
		},
		Value: "false",
	}
}

func newInstanceManagerPodLivenessProbeTimeoutSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNameInstanceManagerPodLivenessProbeTimeout),
		},
		Value: "0",
	}
}

func newLogPathSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNameLogPath),
		},
		Value: "/var/lib/longhorn/logs/",
	}
}

func newDataEngineInterruptModeEnabledSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: string(types.SettingNameDataEngineInterruptModeEnabled),
		},
		Value: "{\"v2\":\"false\"}",
	}
}

func newDataEngineHugepageEnabledSetting() *longhorn.Setting {
	return newSetting(string(types.SettingNameDataEngineHugepageEnabled), `{"v2":"true"}`)
}

func newDataEngineMemorySizeSetting() *longhorn.Setting {
	return newSetting(string(types.SettingNameDataEngineMemorySize), `{"v2":"1024"}`)
}

func fakeInstanceManagerVersionUpdater(im *longhorn.InstanceManager) error {
	im.Status.APIMinVersion = engineapi.MinInstanceManagerAPIVersion
	im.Status.APIVersion = engineapi.CurrentInstanceManagerAPIVersion
	return nil
}

func newTestInstanceManagerController(lhClient *lhfake.Clientset, kubeClient *fake.Clientset, extensionsClient *apiextensionsfake.Clientset,
	informerFactories *util.InformerFactories, controllerID string) (*InstanceManagerController, error) {
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	logger := logrus.StandardLogger()

	proxyConnCounter := util.NewAtomicCounter()
	imc, err := NewInstanceManagerController(logger, ds, scheme.Scheme, kubeClient, TestNamespace, controllerID, TestServiceAccount, proxyConnCounter)
	if err != nil {
		return nil, err
	}
	fakeRecorder := record.NewFakeRecorder(100)
	imc.eventRecorder = fakeRecorder
	for index := range imc.cacheSyncs {
		imc.cacheSyncs[index] = alwaysReady
	}
	imc.versionUpdater = fakeInstanceManagerVersionUpdater

	return imc, nil
}

func (s *TestSuite) TestSyncInstanceManager(c *C) {
	var err error

	testCases := map[string]InstanceManagerTestCase{
		"instance manager change ownership": {
			TestNode1, false, TestNode1,
			&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning},
			TestNode2, longhorn.InstanceManagerStateUnknown, nil, nil, 1,
			longhorn.InstanceManagerStatus{
				OwnerID:       TestNode1,
				CurrentState:  longhorn.InstanceManagerStateRunning,
				IP:            TestIP1,
				APIMinVersion: engineapi.MinInstanceManagerAPIVersion,
				APIVersion:    engineapi.CurrentInstanceManagerAPIVersion,
				Conditions: []longhorn.Condition{
					{
						Type:   longhorn.InstanceManagerConditionTypePodReady,
						Status: longhorn.ConditionStatusTrue,
						Reason: longhorn.InstanceManagerConditionReasonPodRunning,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeNodeReady,
						Status: longhorn.ConditionStatusTrue,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeSettingSynced,
						Status: longhorn.ConditionStatusTrue,
					},
				},
			},
		},
		"instance manager error then restart immediately": {
			TestNode1, false, TestNode1,
			&corev1.PodStatus{PodIP: "", Phase: corev1.PodFailed},
			TestNode1, longhorn.InstanceManagerStateRunning,
			map[string]longhorn.InstanceProcess{ // Process information will be erased in the next reconcile loop.
				TestEngineName: {
					Spec: longhorn.InstanceProcessSpec{
						Name: TestEngineName,
					},
					Status: longhorn.InstanceProcessStatus{
						State:     longhorn.InstanceStateRunning,
						PortStart: 1000,
					},
				},
			},
			map[string]longhorn.InstanceProcess{ // Process information will be erased in the next reconcile loop.
				TestReplicaName: {
					Spec: longhorn.InstanceProcessSpec{
						Name: TestReplicaName,
					},
					Status: longhorn.InstanceProcessStatus{
						State:     longhorn.InstanceStateRunning,
						PortStart: 1000,
					},
				},
			},
			1,
			longhorn.InstanceManagerStatus{
				OwnerID:                 TestNode1,
				CurrentState:            longhorn.InstanceManagerStateError, // The state will become InstanceManagerStateStarting in the next reconcile loop
				IP:                      TestIP1,
				APIMinVersion:           0,
				APIVersion:              0,
				InstanceEngines:         nil, // Transition to InstanceManagerStateError erases process information.
				InstanceEngineFrontends: nil, // Transition to InstanceManagerStateError erases process information.
				InstanceReplicas:        nil, // Transition to InstanceManagerStateError erases process information.
				Conditions: []longhorn.Condition{
					{
						Type:   longhorn.InstanceManagerConditionTypePodReady,
						Status: longhorn.ConditionStatusFalse,
						Reason: longhorn.InstanceManagerConditionReasonPodFailed,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeNodeReady,
						Status: longhorn.ConditionStatusTrue,
					},
				},
			},
		},
		"instance manager node down": {
			TestNode2, true, TestNode1,
			&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning},
			TestNode2, longhorn.InstanceManagerStateRunning, nil, nil, 1,
			longhorn.InstanceManagerStatus{
				OwnerID:       TestNode2,
				CurrentState:  longhorn.InstanceManagerStateUnknown,
				IP:            TestIP1,
				APIMinVersion: engineapi.MinInstanceManagerAPIVersion,
				APIVersion:    engineapi.CurrentInstanceManagerAPIVersion,
				Conditions: []longhorn.Condition{
					{
						Type:   longhorn.InstanceManagerConditionTypePodReady,
						Status: longhorn.ConditionStatusTrue,
						Reason: longhorn.InstanceManagerConditionReasonPodRunning,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeNodeReady,
						Status: longhorn.ConditionStatusFalse,
						Reason: longhorn.InstanceManagerConditionReasonNodeDown,
					},
				},
			},
		},
		"instance manager restarting after error": {
			TestNode1, false, TestNode1,
			&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodPending},
			TestNode1, longhorn.InstanceManagerStateError, nil, nil, 1,
			longhorn.InstanceManagerStatus{
				OwnerID:       TestNode1,
				CurrentState:  longhorn.InstanceManagerStateStarting,
				APIMinVersion: 0,
				APIVersion:    0,
				Conditions: []longhorn.Condition{
					{
						Type:   longhorn.InstanceManagerConditionTypeNodeReady,
						Status: longhorn.ConditionStatusTrue,
					},
				},
			},
		},
		"instance manager running": {
			TestNode1, false, TestNode1,
			&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning},
			TestNode1, longhorn.InstanceManagerStateStarting, nil, nil, 1,
			longhorn.InstanceManagerStatus{
				OwnerID:       TestNode1,
				CurrentState:  longhorn.InstanceManagerStateRunning,
				IP:            TestIP1,
				APIMinVersion: engineapi.MinInstanceManagerAPIVersion,
				APIVersion:    engineapi.CurrentInstanceManagerAPIVersion,
				Conditions: []longhorn.Condition{
					{
						Type:   longhorn.InstanceManagerConditionTypePodReady,
						Status: longhorn.ConditionStatusTrue,
						Reason: longhorn.InstanceManagerConditionReasonPodRunning,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeNodeReady,
						Status: longhorn.ConditionStatusTrue,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeSettingSynced,
						Status: longhorn.ConditionStatusTrue,
					},
				},
			},
		},
		"instance manager starting engine": {
			TestNode1, false, TestNode1,
			nil,
			TestNode1, longhorn.InstanceManagerStateStopped, nil, nil, 1,
			longhorn.InstanceManagerStatus{
				OwnerID:       TestNode1,
				CurrentState:  longhorn.InstanceManagerStateStopped, // The state will become InstanceManagerStateStarting in the next reconcile loop
				APIMinVersion: 0,
				APIVersion:    0,
				Conditions: []longhorn.Condition{
					{
						Type:   longhorn.InstanceManagerConditionTypePodReady,
						Status: longhorn.ConditionStatusFalse,
						Reason: longhorn.InstanceManagerConditionReasonPodNotFound,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeNodeReady,
						Status: longhorn.ConditionStatusTrue,
					},
				},
			},
		},
		"instance manager starting replica": {
			TestNode1, false, TestNode1,
			nil,
			TestNode1, longhorn.InstanceManagerStateStopped, nil, nil, 1,
			longhorn.InstanceManagerStatus{
				OwnerID:       TestNode1,
				CurrentState:  longhorn.InstanceManagerStateStopped, // The state will become InstanceManagerStateStarting in the next reconcile loop
				APIMinVersion: 0,
				APIVersion:    0,
				Conditions: []longhorn.Condition{
					{
						Type:   longhorn.InstanceManagerConditionTypePodReady,
						Status: longhorn.ConditionStatusFalse,
						Reason: longhorn.InstanceManagerConditionReasonPodNotFound,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeNodeReady,
						Status: longhorn.ConditionStatusTrue,
					},
				},
			},
		},
		"instance manager sync IP": {
			TestNode1, false, TestNode1,
			&corev1.PodStatus{PodIP: TestIP2, Phase: corev1.PodRunning},
			TestNode1, longhorn.InstanceManagerStateRunning, nil, nil, 1,
			longhorn.InstanceManagerStatus{
				OwnerID:       TestNode1,
				CurrentState:  longhorn.InstanceManagerStateRunning,
				IP:            TestIP2,
				APIMinVersion: engineapi.MinInstanceManagerAPIVersion,
				APIVersion:    engineapi.CurrentInstanceManagerAPIVersion,
				Conditions: []longhorn.Condition{
					{
						Type:   longhorn.InstanceManagerConditionTypePodReady,
						Status: longhorn.ConditionStatusTrue,
						Reason: longhorn.InstanceManagerConditionReasonPodRunning,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeNodeReady,
						Status: longhorn.ConditionStatusTrue,
					},
					{
						Type:   longhorn.InstanceManagerConditionTypeSettingSynced,
						Status: longhorn.ConditionStatusTrue,
					},
				},
			},
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		lhNodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()

		imc, error := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, tc.controllerID)
		c.Assert(error, IsNil)

		// Controller logic depends on the existence of DefaultInstanceManagerImage Setting and Danger Zone Settings.
		tolerationSetting := newTolerationSetting()
		tolerationSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), tolerationSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(tolerationSetting)
		c.Assert(err, IsNil)

		guaranteedInstanceManagerCPUSetting := newGuaranteedInstanceManagerCPUSetting()
		guaranteedInstanceManagerCPUSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), guaranteedInstanceManagerCPUSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(guaranteedInstanceManagerCPUSetting)
		c.Assert(err, IsNil)
		storageNetworkSetting := newStorageNetworkSetting()
		storageNetworkSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), storageNetworkSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(storageNetworkSetting)
		c.Assert(err, IsNil)
		priorityClassSetting := newPriorityClassSetting()
		priorityClassSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), priorityClassSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(priorityClassSetting)
		c.Assert(err, IsNil)
		v1DataEngineSetting := newV1DataEngineSetting()
		v1DataEngineSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), v1DataEngineSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(v1DataEngineSetting)
		c.Assert(err, IsNil)
		v2DataEngineSetting := newV2DataEngineSetting()
		v2DataEngineSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), v2DataEngineSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(v2DataEngineSetting)
		c.Assert(err, IsNil)
		instanceManagerPodLivenessProbeTimeoutSetting := newInstanceManagerPodLivenessProbeTimeoutSetting()
		instanceManagerPodLivenessProbeTimeoutSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), instanceManagerPodLivenessProbeTimeoutSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(instanceManagerPodLivenessProbeTimeoutSetting)
		c.Assert(err, IsNil)
		logPathSetting := newLogPathSetting()
		logPathSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), logPathSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(logPathSetting)
		c.Assert(err, IsNil)
		dataEngineInterruptModeEnabledSetting := newDataEngineInterruptModeEnabledSetting()
		dataEngineInterruptModeEnabledSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), dataEngineInterruptModeEnabledSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(dataEngineInterruptModeEnabledSetting)
		c.Assert(err, IsNil)

		systemManagedComponentsNodeSelectorSetting := newSystemManagedComponentsNodeSelectorSetting()
		systemManagedComponentsNodeSelectorSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), systemManagedComponentsNodeSelectorSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(systemManagedComponentsNodeSelectorSetting)
		c.Assert(err, IsNil)

		imImageSetting := newDefaultInstanceManagerImageSetting()
		imImageSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), imImageSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(imImageSetting)
		c.Assert(err, IsNil)

		// Create Nodes for test. Conditionally add the first Node.
		if !tc.nodeDown {
			kubeNode1 := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
			kubeNode1.Status.Allocatable = corev1.ResourceList{"cpu": resource.MustParse("4")}
			err = kubeNodeIndexer.Add(kubeNode1)
			c.Assert(err, IsNil)
			_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode1, metav1.CreateOptions{})
			c.Assert(err, IsNil)

			lhNode1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
			err = lhNodeIndexer.Add(lhNode1)
			c.Assert(err, IsNil)
			_, err = lhClient.LonghornV1beta2().Nodes(lhNode1.Namespace).Create(context.TODO(), lhNode1, metav1.CreateOptions{})
			c.Assert(err, IsNil)
		}

		kubeNode2 := newKubernetesNode(TestNode2, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode2.Status.Allocatable = corev1.ResourceList{"cpu": resource.MustParse("4")}
		err = kubeNodeIndexer.Add(kubeNode2)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode2, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		lhNode2 := newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		err = lhNodeIndexer.Add(lhNode2)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().Nodes(lhNode2.Namespace).Create(context.TODO(), lhNode2, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		currentIP := ""
		if tc.currentState == longhorn.InstanceManagerStateRunning || tc.currentState == longhorn.InstanceManagerStateStarting {
			currentIP = TestIP1
		}
		im := newInstanceManager(
			TestInstanceManagerName, tc.currentState,
			tc.currentOwnerID, tc.nodeID, currentIP,
			tc.currentEngines, nil, tc.currentReplicas,
			longhorn.DataEngineTypeV1,
			TestInstanceManagerImage,
			false,
		)
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().InstanceManagers(im.Namespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		if tc.currentPodStatus != nil {
			pod := newPod(tc.currentPodStatus, im.Name, im.Namespace, im.Spec.NodeID)
			var containers []corev1.Container
			containers = append(containers, corev1.Container{
				Name:      "instance-manager",
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"cpu": resource.MustParse("480m")}}},
			)
			pod.Spec.Containers = containers
			err = pIndexer.Add(pod)
			c.Assert(err, IsNil)
			_, err = kubeClient.CoreV1().Pods(im.Namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
			c.Assert(err, IsNil)
		}

		err = imc.syncInstanceManager(getKey(im, c))
		c.Assert(err, IsNil)
		podList, err := kubeClient.CoreV1().Pods(im.Namespace).List(context.TODO(), metav1.ListOptions{})
		c.Assert(err, IsNil)
		c.Assert(podList.Items, HasLen, tc.expectedPodCount)

		// Check the Pod that was created by the Instance Manager.
		if tc.currentPodStatus == nil {
			pod, err := kubeClient.CoreV1().Pods(im.Namespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
			c.Assert(err, IsNil)
			c.Assert(pod.Spec.Containers[0].Name, Equals, "instance-manager")
		}

		// Skip checking imc.instanceManagerMonitorMap since the monitor doesn't work in the unit test.

		updatedIM, err := lhClient.LonghornV1beta2().InstanceManagers(im.Namespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		for i, condition := range updatedIM.Status.Conditions {
			tc.expectedStatus.Conditions[i].LastTransitionTime = condition.LastTransitionTime
			tc.expectedStatus.Conditions[i].LastProbeTime = condition.LastProbeTime
			tc.expectedStatus.Conditions[i].Message = condition.Message
		}
		c.Assert(updatedIM.Status, DeepEquals, tc.expectedStatus)
	}
}

// createDangerZoneSettingsForV2 creates all the danger zone settings required by areDangerZoneSettingsSyncedToIMPod
// with V2 data engine enabled. It auto-generates settings from types.GetDangerZoneSettings() using their
// default values, then overrides specific settings that need non-default values for V2 to function.
// This ensures new danger zone settings are automatically included without manual maintenance.
func createDangerZoneSettingsForV2(c *C, lhClient *lhfake.Clientset, sIndexer cache.Indexer) {
	// Auto-populate all danger zone settings with their definition defaults.
	for settingName := range types.GetDangerZoneSettings() {
		definition, ok := types.GetSettingDefinition(settingName)
		c.Assert(ok, Equals, true, Commentf("missing definition for danger zone setting %q", settingName))
		setting := newSetting(string(settingName), definition.Default)
		setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(setting)
		c.Assert(err, IsNil)
	}

	// Override settings that need specific values for V2 IM tests.
	overrides := map[types.SettingName]string{
		types.SettingNameV2DataEngine:              "true",
		types.SettingNameDataEngineHugepageEnabled: `{"v2":"true"}`,
		types.SettingNameDataEngineMemorySize:      `{"v2":"1024"}`,
		types.SettingNameDataEngineCPUMask:         `{"v2":"0x1"}`,
	}
	for name, value := range overrides {
		setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Get(context.TODO(), string(name), metav1.GetOptions{})
		c.Assert(err, IsNil)
		setting.Value = value
		setting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Update(context.TODO(), setting, metav1.UpdateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Update(setting)
		c.Assert(err, IsNil)
	}

	// Also add non-danger-zone settings that the IM controller needs.
	extraSettings := []*longhorn.Setting{
		newDefaultInstanceManagerImageSetting(),
	}
	for _, setting := range extraSettings {
		setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(setting)
		c.Assert(err, IsNil)
	}
}

func (s *TestSuite) TestHugepagePodDeletionDecision(c *C) {
	type testCase struct {
		nodeHugepageCapacity  string // hugepages-2Mi capacity on the kube node
		podHugepageLimit      string // current hugepages-2Mi limit on the IM pod
		podMemorySize         string // current --spdk-memory-size in the IM pod args
		hugepageDisabled      bool   // if true, override hugepage-enabled setting to false
		extraUnsyncedSetting  bool   // if true, add an extra unsynced setting (priority class)
		expectedPodCount      int    // 0 = pod deleted without recreation, 1 = pod kept or recreated
		expectedHugepageLimit string
	}

	testCases := map[string]testCase{
		"hugepage mismatch, node has enough hugepages, no instances - pod should be deleted and recreated": {
			nodeHugepageCapacity:  "2Gi",
			podHugepageLimit:      "512Mi", // mismatches the setting value of 1024Mi
			podMemorySize:         "512",
			expectedPodCount:      1, // deleted then recreated (net 1)
			expectedHugepageLimit: "1Gi",
		},
		"hugepage mismatch, node has insufficient hugepages, no instances - pod should NOT be deleted": {
			nodeHugepageCapacity:  "256Mi",
			podHugepageLimit:      "512Mi",
			podMemorySize:         "512",
			expectedPodCount:      1, // kept as-is
			expectedHugepageLimit: "512Mi",
		},
		"hugepage mismatch + other unsynced setting, node has insufficient hugepages - pod should NOT be deleted": {
			nodeHugepageCapacity:  "256Mi",
			podHugepageLimit:      "512Mi",
			podMemorySize:         "512",
			extraUnsyncedSetting:  true,
			expectedPodCount:      1, // guard blocks deletion; pod stays as-is
			expectedHugepageLimit: "512Mi",
		},
		"hugepage matches, node has enough hugepages - pod should NOT be deleted": {
			nodeHugepageCapacity:  "2Gi",
			podHugepageLimit:      "1024Mi", // matches the setting value
			podMemorySize:         "1024",
			expectedPodCount:      1, // kept as-is
			expectedHugepageLimit: "1Gi",
		},
		"memory size mismatch with hugepages disabled - pod should be deleted and recreated": {
			nodeHugepageCapacity:  "2Gi",
			podHugepageLimit:      "0",   // hugepages disabled, limit is 0
			podMemorySize:         "512", // stale --spdk-memory-size, setting is 1024
			hugepageDisabled:      true,
			expectedPodCount:      1, // deleted then recreated (net 1)
			expectedHugepageLimit: "0",
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		lhNodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		createDangerZoneSettingsForV2(c, lhClient, sIndexer)

		if tc.hugepageDisabled {
			hpSetting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Get(context.TODO(), string(types.SettingNameDataEngineHugepageEnabled), metav1.GetOptions{})
			c.Assert(err, IsNil)
			hpSetting.Value = `{"v2":"false"}`
			hpSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Update(context.TODO(), hpSetting, metav1.UpdateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Update(hpSetting)
			c.Assert(err, IsNil)
		}

		// If we want an extra unsynced setting, override priority class to a value that won't match the pod.
		if tc.extraUnsyncedSetting {
			pcSetting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Get(context.TODO(), string(types.SettingNamePriorityClass), metav1.GetOptions{})
			c.Assert(err, IsNil)
			pcSetting.Value = "system-cluster-critical"
			pcSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Update(context.TODO(), pcSetting, metav1.UpdateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Update(pcSetting)
			c.Assert(err, IsNil)
		}

		// Create kubernetes node with hugepage capacity.
		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Status.Allocatable = corev1.ResourceList{
			"cpu":                                resource.MustParse("4"),
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse(tc.nodeHugepageCapacity),
		}
		kubeNode.Status.Capacity = corev1.ResourceList{
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse(tc.nodeHugepageCapacity),
		}
		err = kubeNodeIndexer.Add(kubeNode)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		err = lhNodeIndexer.Add(lhNode)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().Nodes(lhNode.Namespace).Create(context.TODO(), lhNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		// Create a V2 running IM with no instances.
		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestNode1, TestNode1, TestIP1,
			nil, nil, nil,
			longhorn.DataEngineTypeV2,
			TestInstanceManagerImage,
			false,
		)
		// Set DataEngineStatus to match settings so CPU mask and interrupt mode are "applied".
		im.Status.DataEngineStatus.V2.CPUMask = "0x1"
		im.Status.DataEngineStatus.V2.InterruptModeEnabled = "false"
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().InstanceManagers(im.Namespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		// Create a pod with the specified hugepage limit and memory size (may or may not match the setting).
		pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
		pod.Spec.Containers = []corev1.Container{{
			Name:    "instance-manager",
			Command: []string{"instance-manager"},
			Args:    []string{"--spdk-memory-size", tc.podMemorySize},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"cpu": resource.MustParse("480m")},
				Limits: corev1.ResourceList{
					corev1.ResourceName("hugepages-2Mi"): resource.MustParse(tc.podHugepageLimit),
				},
			},
		}}
		err = pIndexer.Add(pod)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Pods(im.Namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		err = imc.syncInstanceManager(getKey(im, c))
		c.Assert(err, IsNil)

		podList, err := kubeClient.CoreV1().Pods(im.Namespace).List(context.TODO(), metav1.ListOptions{})
		c.Assert(err, IsNil)
		c.Assert(podList.Items, HasLen, tc.expectedPodCount, Commentf("test case: %v", name))
		if tc.expectedPodCount == 1 {
			hugepageLimit := podList.Items[0].Spec.Containers[0].Resources.Limits[corev1.ResourceName("hugepages-2Mi")]
			c.Assert(hugepageLimit.String(), Equals, tc.expectedHugepageLimit, Commentf("test case: %v", name))
		}
	}
}

func (s *TestSuite) TestNodeHasEnoughHugepageTotalCapacity(c *C) {
	type testCase struct {
		allocatable string
		capacity    string
		expected    bool
	}

	testCases := map[string]testCase{
		"prefer allocatable when present": {
			allocatable: "512Mi",
			capacity:    "2Gi",
			expected:    false,
		},
		"fallback to capacity when allocatable missing": {
			capacity: "2Gi",
			expected: true,
		},
		"allocatable enough": {
			allocatable: "2Gi",
			capacity:    "512Mi",
			expected:    true,
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		for _, setting := range []*longhorn.Setting{
			newDataEngineHugepageEnabledSetting(),
			newDataEngineMemorySizeSetting(),
		} {
			setting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Add(setting)
			c.Assert(err, IsNil)
		}

		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Status.Capacity = corev1.ResourceList{}
		if tc.capacity != "" {
			kubeNode.Status.Capacity[corev1.ResourceName("hugepages-2Mi")] = resource.MustParse(tc.capacity)
		}
		kubeNode.Status.Allocatable = corev1.ResourceList{}
		if tc.allocatable != "" {
			kubeNode.Status.Allocatable[corev1.ResourceName("hugepages-2Mi")] = resource.MustParse(tc.allocatable)
		}

		err = kubeNodeIndexer.Add(kubeNode)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestNode1,
			TestNode1,
			TestIP1,
			nil,
			nil,
			nil,
			longhorn.DataEngineTypeV2,
			TestInstanceManagerImage,
			false,
		)

		ok, err := imc.nodeHasEnoughHugepageTotalCapacity(im)
		c.Assert(err, IsNil)
		c.Assert(ok, Equals, tc.expected)
	}
}

func (s *TestSuite) TestResolveCPUIsolationEnabled(c *C) {
	type testCase struct {
		imOverride       string
		interruptMode    string
		isolationSetting string
		expected         bool
	}

	testCases := map[string]testCase{
		"polling mode inherits the enabled isolation setting": {
			interruptMode:    longhorn.FalseValue,
			isolationSetting: longhorn.TrueValue,
			expected:         true,
		},
		"polling mode inherits the disabled isolation setting": {
			interruptMode:    longhorn.FalseValue,
			isolationSetting: longhorn.FalseValue,
			expected:         false,
		},
		"interrupt mode disables isolation regardless of the setting": {
			interruptMode:    longhorn.TrueValue,
			isolationSetting: longhorn.TrueValue,
			expected:         false,
		},
		"interrupt mode wins over the instance manager override": {
			imOverride:       longhorn.TrueValue,
			interruptMode:    longhorn.TrueValue,
			isolationSetting: longhorn.TrueValue,
			expected:         false,
		},
		"instance manager override wins over the isolation setting in polling mode": {
			imOverride:       longhorn.FalseValue,
			interruptMode:    longhorn.FalseValue,
			isolationSetting: longhorn.TrueValue,
			expected:         false,
		},
		"instance manager override enables isolation in polling mode": {
			imOverride:       longhorn.TrueValue,
			interruptMode:    longhorn.FalseValue,
			isolationSetting: longhorn.FalseValue,
			expected:         true,
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		for _, setting := range []*longhorn.Setting{
			newSetting(string(types.SettingNameDataEngineInterruptModeEnabled), fmt.Sprintf(`{"v2":%q}`, tc.interruptMode)),
			newSetting(string(types.SettingNameDataEngineCPUIsolationEnabled), fmt.Sprintf(`{"v2":%q}`, tc.isolationSetting)),
		} {
			setting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Add(setting)
			c.Assert(err, IsNil)
		}

		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestNode1,
			TestNode1,
			TestIP1,
			nil,
			nil,
			nil,
			longhorn.DataEngineTypeV2,
			TestInstanceManagerImage,
			false,
		)
		im.Spec.DataEngineSpec.V2.CPUIsolationEnabled = tc.imOverride

		enabled, err := imc.resolveCPUIsolationEnabled(im)
		c.Assert(err, IsNil)
		c.Assert(enabled, Equals, tc.expected, Commentf("test case: %v", name))
	}
}

func (s *TestSuite) TestIsResponsibleForSetting(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	responsible := map[types.SettingName]bool{
		types.SettingNameDataEngineInterruptModeEnabled: true,
		types.SettingNameDataEngineCPUIsolationEnabled:  true,
		types.SettingNameDataEngineCPUMask:              true,
		types.SettingNameDataEngineHugepageEnabled:      true,
		types.SettingNameBackupTarget:                   false,
	}

	for settingName, expected := range responsible {
		setting := newSetting(string(settingName), "")
		c.Assert(imc.isResponsibleForSetting(setting), Equals, expected, Commentf("setting: %v", settingName))
	}
}

// TestInterruptModeSettingRecreatesPodWithoutCPUIsolation covers the whole
// setting-update-to-pod-recreation path: enabling interrupt mode must make the
// CPU isolation flags unsynced so the idle V2 instance-manager pod is replaced
// by one running in interrupt mode without host CPU isolation.
func (s *TestSuite) TestInterruptModeSettingRecreatesPodWithoutCPUIsolation(c *C) {
	type testCase struct {
		interruptModeEnabled bool
		expectRecreated      bool
	}

	testCases := map[string]testCase{
		"polling mode keeps the pod with CPU isolation flags": {
			interruptModeEnabled: false,
			expectRecreated:      false,
		},
		"interrupt mode recreates the pod without CPU isolation flags": {
			interruptModeEnabled: true,
			expectRecreated:      true,
		},
	}

	isolationArgs := []string{"--enable-irq-affinity", "--enable-workqueue-affinity", "--enable-rps"}
	hasArg := func(args []string, target string) bool {
		for _, arg := range args {
			if arg == target {
				return true
			}
		}
		return false
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		lhNodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		createDangerZoneSettingsForV2(c, lhClient, sIndexer)

		// Set the value explicitly because the setting default is not polling mode.
		imSetting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Get(context.TODO(), string(types.SettingNameDataEngineInterruptModeEnabled), metav1.GetOptions{})
		c.Assert(err, IsNil)
		imSetting.Value = fmt.Sprintf(`{"v2":"%v"}`, tc.interruptModeEnabled)
		imSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Update(context.TODO(), imSetting, metav1.UpdateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Update(imSetting)
		c.Assert(err, IsNil)

		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Status.Allocatable = corev1.ResourceList{
			"cpu":                                resource.MustParse("4"),
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("2Gi"),
		}
		kubeNode.Status.Capacity = corev1.ResourceList{
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("2Gi"),
		}
		err = kubeNodeIndexer.Add(kubeNode)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		err = lhNodeIndexer.Add(lhNode)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().Nodes(lhNode.Namespace).Create(context.TODO(), lhNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		// A running V2 IM with no instances, started in polling mode with CPU isolation.
		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestNode1, TestNode1, TestIP1,
			nil, nil, nil,
			longhorn.DataEngineTypeV2,
			TestInstanceManagerImage,
			false,
		)
		im.Status.DataEngineStatus.V2.CPUMask = "0x1"
		im.Status.DataEngineStatus.V2.InterruptModeEnabled = longhorn.FalseValue
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().InstanceManagers(im.Namespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		// The default large pool size is above SPDK's built-in default, so a pod created
		// with the default setting carries the flag and is considered synced.
		podArgs := append([]string{
			"--spdk-memory-size", "1024",
			"--spdk-iobuf-large-pool-size", fmt.Sprintf("%d", types.DefaultIobufLargePoolSize),
		}, isolationArgs...)
		pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
		pod.Spec.Containers = []corev1.Container{{
			Name:    "instance-manager",
			Command: []string{"instance-manager"},
			Args:    podArgs,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"cpu": resource.MustParse("480m")},
				Limits: corev1.ResourceList{
					corev1.ResourceName("hugepages-2Mi"): resource.MustParse("1024Mi"),
				},
			},
		}}
		err = pIndexer.Add(pod)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Pods(im.Namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		err = imc.syncInstanceManager(getKey(im, c))
		c.Assert(err, IsNil)

		podList, err := kubeClient.CoreV1().Pods(im.Namespace).List(context.TODO(), metav1.ListOptions{})
		c.Assert(err, IsNil)
		c.Assert(podList.Items, HasLen, 1, Commentf("test case: %v", name))

		args := podList.Items[0].Spec.Containers[0].Args
		if !tc.expectRecreated {
			c.Assert(args, DeepEquals, podArgs, Commentf("test case: %v", name))
			continue
		}

		c.Assert(hasArg(args, "--spdk-interrupt-mode"), Equals, true, Commentf("test case: %v, args: %v", name, args))
		for _, isolationArg := range isolationArgs {
			c.Assert(hasArg(args, isolationArg), Equals, false, Commentf("test case: %v, args: %v", name, args))
		}
	}
}

func (s *TestSuite) TestDedicatedMainCoreSettingRecreatesPod(c *C) {
	type testCase struct {
		dedicatedMainCoreEnabled bool
		podHasFlag               bool
		expectRecreated          bool
	}

	testCases := map[string]testCase{
		"default keeps a pod without the flag": {
			dedicatedMainCoreEnabled: true,
			podHasFlag:               false,
			expectRecreated:          false,
		},
		"disabling recreates the pod with the flag": {
			dedicatedMainCoreEnabled: false,
			podHasFlag:               false,
			expectRecreated:          true,
		},
		"disabled keeps a pod with the flag": {
			dedicatedMainCoreEnabled: false,
			podHasFlag:               true,
			expectRecreated:          false,
		},
		"re-enabling recreates the pod without the flag": {
			dedicatedMainCoreEnabled: true,
			podHasFlag:               true,
			expectRecreated:          true,
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		lhNodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		createDangerZoneSettingsForV2(c, lhClient, sIndexer)

		setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Get(context.TODO(), string(types.SettingNameDataEngineDedicatedMainCoreEnabled), metav1.GetOptions{})
		c.Assert(err, IsNil)
		setting.Value = fmt.Sprintf(`{"v2":"%t"}`, tc.dedicatedMainCoreEnabled)
		setting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Update(context.TODO(), setting, metav1.UpdateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Update(setting)
		c.Assert(err, IsNil)

		// The pod args below are for polling mode, but the setting default is interrupt mode.
		imSetting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Get(context.TODO(), string(types.SettingNameDataEngineInterruptModeEnabled), metav1.GetOptions{})
		c.Assert(err, IsNil)
		imSetting.Value = `{"v2":"false"}`
		imSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Update(context.TODO(), imSetting, metav1.UpdateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Update(imSetting)
		c.Assert(err, IsNil)

		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Status.Allocatable = corev1.ResourceList{
			"cpu":                                resource.MustParse("4"),
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("2Gi"),
		}
		kubeNode.Status.Capacity = corev1.ResourceList{
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("2Gi"),
		}
		err = kubeNodeIndexer.Add(kubeNode)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		err = lhNodeIndexer.Add(lhNode)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().Nodes(lhNode.Namespace).Create(context.TODO(), lhNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestNode1, TestNode1, TestIP1,
			nil, nil, nil,
			longhorn.DataEngineTypeV2,
			TestInstanceManagerImage,
			false,
		)
		im.Status.DataEngineStatus.V2.CPUMask = "0x1"
		im.Status.DataEngineStatus.V2.InterruptModeEnabled = longhorn.FalseValue
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().InstanceManagers(im.Namespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		// Every other danger zone setting is at its default, which these args match.
		podArgs := []string{
			"--spdk-memory-size", "1024",
			"--spdk-iobuf-large-pool-size", fmt.Sprintf("%d", types.DefaultIobufLargePoolSize),
			"--enable-irq-affinity", "--enable-workqueue-affinity", "--enable-rps",
		}
		if tc.podHasFlag {
			podArgs = append(podArgs, "--spdk-no-dedicated-main-core")
		}
		pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
		pod.Spec.Containers = []corev1.Container{{
			Name:    "instance-manager",
			Command: []string{"instance-manager"},
			Args:    podArgs,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"cpu": resource.MustParse("480m")},
				Limits: corev1.ResourceList{
					corev1.ResourceName("hugepages-2Mi"): resource.MustParse("1024Mi"),
				},
			},
		}}
		err = pIndexer.Add(pod)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Pods(im.Namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		err = imc.syncInstanceManager(getKey(im, c))
		c.Assert(err, IsNil)

		podList, err := kubeClient.CoreV1().Pods(im.Namespace).List(context.TODO(), metav1.ListOptions{})
		c.Assert(err, IsNil)
		c.Assert(podList.Items, HasLen, 1, Commentf("test case: %v", name))

		args := podList.Items[0].Spec.Containers[0].Args
		if !tc.expectRecreated {
			c.Assert(args, DeepEquals, podArgs, Commentf("test case: %v", name))
			continue
		}
		c.Assert(slices.Contains(args, "--spdk-no-dedicated-main-core"), Equals, !tc.dedicatedMainCoreEnabled, Commentf("test case: %v, args: %v", name, args))
	}
}

// TestDedicatedMainCoreSettingSyncedForNonV2 verifies that the dedicated main core setting,
// whose value is defined only for the v2 data engine, is treated as synced for the other
// data engines instead of failing their instance manager sync.
func (s *TestSuite) TestDedicatedMainCoreSettingSyncedForNonV2(c *C) {
	imc := &InstanceManagerController{}
	for _, dataEngine := range []longhorn.DataEngineType{longhorn.DataEngineTypeV1, longhorn.DataEngineTypeLocal} {
		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestOwnerID1, TestNode1, TestIP1,
			nil, nil, nil,
			dataEngine,
			TestInstanceManagerImage,
			false,
		)
		synced, err := imc.isSettingDedicatedMainCoreEnabledSynced(im, &corev1.Pod{})
		c.Assert(err, IsNil, Commentf("data engine: %v", dataEngine))
		c.Assert(synced, Equals, true, Commentf("data engine: %v", dataEngine))
	}
}

func (s *TestSuite) TestInitiatorOnlyModeRecreatesPod(c *C) {
	type testCase struct {
		initiatorOnly    bool
		podHasFlag       bool
		initiatorOnlyPod bool
		efRunning        bool
		upgrading        bool
		expectRecreated  bool
	}

	testCases := map[string]testCase{
		"full keeps a pod without the flag":              {initiatorOnly: false, podHasFlag: false, expectRecreated: false},
		"initiator-only keeps a pod with the flag":       {initiatorOnly: true, podHasFlag: true, expectRecreated: false},
		"switching to initiator-only recreates the pod":  {initiatorOnly: true, podHasFlag: false, expectRecreated: true},
		"switching to full recreates the pod":            {initiatorOnly: false, podHasFlag: true, expectRecreated: true},
		"switching keeps the pod while an instance runs": {initiatorOnly: true, podHasFlag: false, efRunning: true, expectRecreated: false},
		"initiator-only pod ignores the SPDK settings":   {initiatorOnly: true, initiatorOnlyPod: true, expectRecreated: false},
		"an upgrade in progress records the mode":        {initiatorOnly: true, initiatorOnlyPod: true, upgrading: true, expectRecreated: false},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		lhNodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		createDangerZoneSettingsForV2(c, lhClient, sIndexer)

		// The full pod args below are for polling mode, but the setting default is interrupt mode.
		imSetting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Get(context.TODO(), string(types.SettingNameDataEngineInterruptModeEnabled), metav1.GetOptions{})
		c.Assert(err, IsNil)
		imSetting.Value = `{"v2":"false"}`
		imSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Update(context.TODO(), imSetting, metav1.UpdateOptions{})
		c.Assert(err, IsNil)
		c.Assert(sIndexer.Update(imSetting), IsNil)

		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Status.Allocatable = corev1.ResourceList{
			"cpu":                                resource.MustParse("4"),
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("2Gi"),
		}
		kubeNode.Status.Capacity = corev1.ResourceList{
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("2Gi"),
		}
		err = kubeNodeIndexer.Add(kubeNode)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		err = lhNodeIndexer.Add(lhNode)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().Nodes(lhNode.Namespace).Create(context.TODO(), lhNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		if tc.upgrading {
			imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
			err = imuIndexer.Add(newInstanceManagerUpgrade("imu", TestNode1, TestInstanceManagerImage, longhorn.InstanceManagerUpgradeStatePending))
			c.Assert(err, IsNil)
		}

		var efs map[string]longhorn.InstanceProcess
		if tc.efRunning {
			efs = map[string]longhorn.InstanceProcess{TestVolumeName + "-ef": {Status: longhorn.InstanceProcessStatus{State: longhorn.InstanceStateRunning}}}
		}
		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestNode1, TestNode1, TestIP1,
			nil, efs, nil,
			longhorn.DataEngineTypeV2,
			TestInstanceManagerImage,
			false,
		)
		im.Status.DataEngineStatus.V2.CPUMask = "0x1"
		im.Status.DataEngineStatus.V2.InterruptModeEnabled = longhorn.FalseValue
		im.Spec.DataEngineSpec.V2.InitiatorOnly = tc.initiatorOnly
		// The recorded mode starts out wrong, as after a status update that failed.
		im.Status.DataEngineStatus.V2.InitiatorOnly = !tc.podHasFlag && !tc.initiatorOnlyPod
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)
		_, err = lhClient.LonghornV1beta2().InstanceManagers(im.Namespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		// Every other danger zone setting is at its default, which these args match.
		podArgs := []string{
			"--spdk-memory-size", "1024",
			"--spdk-iobuf-large-pool-size", fmt.Sprintf("%d", types.DefaultIobufLargePoolSize),
			"--enable-irq-affinity", "--enable-workqueue-affinity", "--enable-rps",
		}
		if tc.podHasFlag {
			podArgs = append(podArgs, instanceManagerInitiatorOnlyArg)
		}
		hugepageLimits := corev1.ResourceList{
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("1024Mi"),
		}
		if tc.initiatorOnlyPod {
			podArgs = []string{"start-spdk-tgt", "--longhorn-control-path", types.DefaultControlPath, "--enable-spdk", "--debug", "daemon", "--spdk-enabled", "--listen", "0.0.0.0:8500", instanceManagerInitiatorOnlyArg}
			hugepageLimits = nil
		}
		pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
		pod.Spec.Containers = []corev1.Container{{
			Name:    "instance-manager",
			Command: []string{"instance-manager"},
			Args:    podArgs,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"cpu": resource.MustParse("480m")},
				Limits:   hugepageLimits,
			},
		}}
		err = pIndexer.Add(pod)
		c.Assert(err, IsNil)
		_, err = kubeClient.CoreV1().Pods(im.Namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		err = imc.syncInstanceManager(getKey(im, c))
		c.Assert(err, IsNil)

		podList, err := kubeClient.CoreV1().Pods(im.Namespace).List(context.TODO(), metav1.ListOptions{})
		c.Assert(err, IsNil)
		c.Assert(podList.Items, HasLen, 1, Commentf("test case: %v", name))

		args := podList.Items[0].Spec.Containers[0].Args
		updatedIM, err := lhClient.LonghornV1beta2().InstanceManagers(im.Namespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(updatedIM.Status.DataEngineStatus.V2.InitiatorOnly, Equals, slices.Contains(podArgs, instanceManagerInitiatorOnlyArg), Commentf("test case: %v", name))
		if !tc.expectRecreated {
			c.Assert(args, DeepEquals, podArgs, Commentf("test case: %v", name))
			continue
		}
		c.Assert(slices.Contains(args, instanceManagerInitiatorOnlyArg), Equals, tc.initiatorOnly, Commentf("test case: %v, args: %v", name, args))

		container := podList.Items[0].Spec.Containers[0]
		_, hasHugepageLimit := container.Resources.Limits[corev1.ResourceName("hugepages-2Mi")]
		livenessCommand := strings.Join(container.LivenessProbe.Exec.Command, " ")
		hasHugepageVolume := false
		for _, v := range podList.Items[0].Spec.Volumes {
			if v.EmptyDir != nil && v.EmptyDir.Medium == corev1.StorageMediumHugePages {
				hasHugepageVolume = true
			}
		}
		hasHugepageMount := false
		for _, m := range container.VolumeMounts {
			if m.Name == instanceManagerHugepageVolumeName {
				hasHugepageMount = true
			}
		}
		if tc.initiatorOnly {
			c.Assert(args, DeepEquals, []string{"start-spdk-tgt", "--longhorn-control-path", types.DefaultControlPath, "--enable-spdk", "--debug",
				"daemon", "--spdk-enabled", "--listen", "0.0.0.0:8500", instanceManagerInitiatorOnlyArg}, Commentf("test case: %v", name))
			c.Assert(hasHugepageLimit, Equals, false, Commentf("test case: %v", name))
			c.Assert(hasHugepageVolume, Equals, false, Commentf("test case: %v", name))
			c.Assert(hasHugepageMount, Equals, false, Commentf("test case: %v", name))
			c.Assert(container.Lifecycle, IsNil, Commentf("test case: %v", name))
			c.Assert(strings.HasSuffix(livenessCommand, "--data-engine v2 --initiator-only"), Equals, true, Commentf("test case: %v, liveness: %v", name, livenessCommand))
			continue
		}
		c.Assert(args[0], Equals, "start-spdk-tgt", Commentf("test case: %v, args: %v", name, args))
		c.Assert(hasHugepageLimit, Equals, true, Commentf("test case: %v", name))
		c.Assert(hasHugepageVolume, Equals, true, Commentf("test case: %v", name))
		c.Assert(hasHugepageMount, Equals, true, Commentf("test case: %v", name))
		c.Assert(container.Lifecycle, NotNil, Commentf("test case: %v", name))
		c.Assert(strings.Contains(livenessCommand, "--initiator-only"), Equals, false, Commentf("test case: %v, liveness: %v", name, livenessCommand))
	}
}

// TestHandlePodRecreatesPodWithOutdatedCPURequest verifies that the instance manager controller,
// not the setting controller, recreates a pod that cannot be resized in place once no instances
// are running on it.
func (s *TestSuite) TestHandlePodRecreatesPodWithOutdatedCPURequest(c *C) {
	testCases := map[string]struct {
		instanceRunning bool
		expectedCPU     string
	}{
		"idle pod is recreated with the configured CPU request": {
			expectedCPU: "480m",
		},
		"pod with running instances is kept": {
			instanceRunning: true,
			expectedCPU:     "200m",
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		lhNodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		createDangerZoneSettingsForV2(c, lhClient, sIndexer)

		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Status.NodeInfo.KubeletVersion = "v1.35.0"
		kubeNode.Status.Allocatable = corev1.ResourceList{
			"cpu":                                resource.MustParse("4"),
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("2Gi"),
		}
		kubeNode.Status.Capacity = corev1.ResourceList{
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("2Gi"),
		}
		c.Assert(kubeNodeIndexer.Add(kubeNode), IsNil)
		_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		c.Assert(lhNodeIndexer.Add(lhNode), IsNil)
		_, err = lhClient.LonghornV1beta2().Nodes(lhNode.Namespace).Create(context.TODO(), lhNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		// V2 instance manager pods cannot be resized in place, so an outdated CPU request needs a new pod.
		var replicas map[string]longhorn.InstanceProcess
		if tc.instanceRunning {
			replicas = map[string]longhorn.InstanceProcess{
				TestReplicaName: {Status: longhorn.InstanceProcessStatus{State: longhorn.InstanceStateRunning}},
			}
		}
		im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1,
			nil, nil, replicas, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		im.Status.DataEngineStatus.V2.CPUMask = "0x1"
		im.Status.DataEngineStatus.V2.InterruptModeEnabled = longhorn.FalseValue
		c.Assert(imIndexer.Add(im), IsNil)
		_, err = lhClient.LonghornV1beta2().InstanceManagers(im.Namespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
		pod.Spec.Containers = []corev1.Container{{
			Name:    "instance-manager",
			Command: []string{"instance-manager"},
			Args: []string{
				"--spdk-memory-size", "1024",
				"--spdk-iobuf-large-pool-size", fmt.Sprintf("%d", types.DefaultIobufLargePoolSize),
				"--enable-irq-affinity", "--enable-workqueue-affinity", "--enable-rps",
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{"cpu": resource.MustParse("200m")},
				Limits: corev1.ResourceList{
					corev1.ResourceName("hugepages-2Mi"): resource.MustParse("1024Mi"),
				},
			},
		}}
		c.Assert(pIndexer.Add(pod), IsNil)
		_, err = kubeClient.CoreV1().Pods(im.Namespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)

		err = imc.handlePod(im)
		c.Assert(err, IsNil, Commentf("test case: %v", name))

		podList, err := kubeClient.CoreV1().Pods(im.Namespace).List(context.TODO(), metav1.ListOptions{})
		c.Assert(err, IsNil)
		c.Assert(podList.Items, HasLen, 1, Commentf("test case: %v", name))
		cpu := podList.Items[0].Spec.Containers[0].Resources.Requests[corev1.ResourceCPU]
		c.Assert(cpu.Cmp(resource.MustParse(tc.expectedCPU)), Equals, 0, Commentf("test case: %v, CPU request: %v", name, cpu.String()))
	}
}

func (s *TestSuite) TestHandleErrRetriesNotServingInstanceManager(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	syncAPIVersion := func(versionErr error) error {
		im := &longhorn.InstanceManager{
			Status: longhorn.InstanceManagerStatus{
				CurrentState:    longhorn.InstanceManagerStateRunning,
				APIVersion:      engineapi.UnknownInstanceManagerAPIVersion,
				ProxyAPIVersion: engineapi.UnknownInstanceManagerProxyAPIVersion,
			},
		}
		imc.versionUpdater = func(*longhorn.InstanceManager) error { return versionErr }
		return errors.Wrapf(imc.syncInstanceManagerAPIVersion(im), "failed to sync instance manager for %v", "im")
	}

	testCases := map[string]struct {
		versionErr error
		retried    bool
	}{
		"services not listening yet": {
			versionErr: errors.Wrap(status.Error(codes.Unavailable, "connection refused"), "failed to check client connection"),
			retried:    true,
		},
		"services too slow to answer": {
			versionErr: status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
			retried:    true,
		},
		"permanent gRPC failure": {
			versionErr: status.Error(codes.Unimplemented, "unknown service"),
			retried:    false,
		},
		"non-gRPC failure": {
			versionErr: fmt.Errorf("invalid instance manager"),
			retried:    false,
		},
	}
	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)
		syncErr := syncAPIVersion(tc.versionErr)
		c.Assert(errors.Is(syncErr, errInstanceManagerNotServing), Equals, tc.retried, Commentf(name))

		// A transient error keeps the key queued with backoff, others are dropped after maxRetries.
		key := TestNamespace + "/" + name
		for i := 0; i < maxRetries+1; i++ {
			imc.handleErr(syncErr, key)
		}
		if tc.retried {
			c.Assert(imc.queue.NumRequeues(key), Equals, maxRetries+1, Commentf(name))
		} else {
			c.Assert(imc.queue.NumRequeues(key), Equals, 0, Commentf(name))
		}
	}
}

func TestSyncInstanceManagerAPIVersion(t *testing.T) {
	const oldVersion, newVersion = 8, 9
	unavailable := errors.Wrap(status.Error(codes.Unavailable, "connection refused"), "failed to check client connection")

	testCases := map[string]struct {
		dataEngine   longhorn.DataEngineType
		state        longhorn.InstanceManagerState
		knownVersion int
		versionErr   error

		expectedQueried    bool
		expectedVersion    int
		expectedRequeued   bool
		expectedNotServing bool
	}{
		"v2 container upgraded in place while running": {
			dataEngine:      longhorn.DataEngineTypeV2,
			state:           longhorn.InstanceManagerStateRunning,
			knownVersion:    oldVersion,
			expectedQueried: true,
			expectedVersion: newVersion,
		},
		"v2 container restarting keeps the known versions without failing the sync": {
			dataEngine:       longhorn.DataEngineTypeV2,
			state:            longhorn.InstanceManagerStateRunning,
			knownVersion:     oldVersion,
			versionErr:       unavailable,
			expectedQueried:  true,
			expectedVersion:  oldVersion,
			expectedRequeued: true,
		},
		"v2 permanent refresh failure is not retried": {
			dataEngine:      longhorn.DataEngineTypeV2,
			state:           longhorn.InstanceManagerStateRunning,
			knownVersion:    oldVersion,
			versionErr:      status.Error(codes.Unimplemented, "unknown service"),
			expectedQueried: true,
			expectedVersion: oldVersion,
		},
		"v2 unknown versions still fail the sync when not serving": {
			dataEngine:         longhorn.DataEngineTypeV2,
			state:              longhorn.InstanceManagerStateRunning,
			versionErr:         unavailable,
			expectedQueried:    true,
			expectedNotServing: true,
		},
		"v2 unknown state is not queried": {
			dataEngine:      longhorn.DataEngineTypeV2,
			state:           longhorn.InstanceManagerStateUnknown,
			knownVersion:    oldVersion,
			expectedVersion: oldVersion,
		},
		"v1 known versions are not refreshed": {
			dataEngine:      longhorn.DataEngineTypeV1,
			state:           longhorn.InstanceManagerStateRunning,
			knownVersion:    oldVersion,
			expectedVersion: oldVersion,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			queue := &delayRecordingQueue{delayed: map[any]time.Duration{}}
			queried := false
			imc := &InstanceManagerController{
				baseController: &baseController{logger: logrus.NewEntry(logrus.StandardLogger()), queue: queue},
				versionUpdater: func(im *longhorn.InstanceManager) error {
					queried = true
					if tc.versionErr != nil {
						return tc.versionErr
					}
					im.Status.APIVersion = newVersion
					im.Status.ProxyAPIVersion = newVersion
					return nil
				},
			}
			im := &longhorn.InstanceManager{
				ObjectMeta: metav1.ObjectMeta{Namespace: TestNamespace, Name: TestInstanceManagerName},
				Spec:       longhorn.InstanceManagerSpec{DataEngine: tc.dataEngine},
				Status: longhorn.InstanceManagerStatus{
					CurrentState:    tc.state,
					APIVersion:      tc.knownVersion,
					ProxyAPIVersion: tc.knownVersion,
				},
			}

			err := imc.syncInstanceManagerAPIVersion(im)

			if tc.expectedNotServing {
				require.True(t, errors.Is(err, errInstanceManagerNotServing))
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.expectedQueried, queried)
			require.Equal(t, tc.expectedVersion, im.Status.APIVersion)
			require.Equal(t, tc.expectedVersion, im.Status.ProxyAPIVersion)
			if tc.expectedRequeued {
				require.Equal(t, map[any]time.Duration{
					TestNamespace + "/" + TestInstanceManagerName: instanceManagerVersionRefreshRetryInterval,
				}, queue.delayed)
			} else {
				require.Empty(t, queue.delayed)
			}
		})
	}
}

func newInstanceManagerPodWithCPURequest(name, nodeID, cpuRequest string, phase corev1.PodPhase, dataEngine longhorn.DataEngineType) *corev1.Pod {
	pod := newPod(&corev1.PodStatus{Phase: phase}, name, TestNamespace, nodeID)
	pod.Labels = types.GetInstanceManagerLabels(nodeID, TestInstanceManagerImage, longhorn.InstanceManagerTypeAllInOne, dataEngine)
	resources := corev1.ResourceRequirements{}
	if cpuRequest != "" {
		resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpuRequest)}
	}
	pod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Resources: resources}}
	return pod
}

func newKubernetesNodeWithKubeletVersion(name, kubeletVersion string) *corev1.Node {
	node := newKubernetesNode(name, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	node.Status.NodeInfo.KubeletVersion = kubeletVersion
	node.Status.Allocatable = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}
	return node
}

func drainFakeRecorderEvents(recorder *record.FakeRecorder) []string {
	events := []string{}
	for {
		select {
		case event := <-recorder.Events:
			events = append(events, event)
		default:
			return events
		}
	}
}

func (s *TestSuite) TestSyncGuaranteedInstanceManagerCPU(c *C) {
	// The guaranteed instance manager CPU setting of 12% on a 4-CPU node results in a 480m request.
	defaultSettingValue := `{"v1":"12","v2":"12"}`

	testCases := map[string]struct {
		kubeletVersion string
		lhNodeMissing  bool
		imState        longhorn.InstanceManagerState
		settingValue   string
		podCPU         string
		podCondition   *corev1.PodCondition
		resizeErr      error

		expectedResult     bool
		expectedErr        bool
		expectedResizedCPU string
		expectedEvent      string
	}{
		"resize the CPU request in place": {
			kubeletVersion:     "v1.35.0",
			podCPU:             "200m",
			expectedResult:     true,
			expectedResizedCPU: "480m",
			expectedEvent:      "Normal " + constant.EventReasonResizing,
		},
		"kubelet version with distribution suffix supports resize": {
			kubeletVersion:     "v1.35.2+k3s1",
			podCPU:             "200m",
			expectedResult:     true,
			expectedResizedCPU: "480m",
			expectedEvent:      "Normal " + constant.EventReasonResizing,
		},
		"kubelet version with pre-release suffix supports resize": {
			kubeletVersion:     "v1.36.1-eks-1234567",
			podCPU:             "200m",
			expectedResult:     true,
			expectedResizedCPU: "480m",
			expectedEvent:      "Normal " + constant.EventReasonResizing,
		},
		"kubelet older than v1.35 does not support resize": {
			kubeletVersion: "v1.34.3",
			podCPU:         "200m",
		},
		"unknown kubelet version does not support resize": {
			kubeletVersion: "",
			podCPU:         "200m",
		},
		"pod without CPU request cannot change its QoS class in place": {
			kubeletVersion: "v1.35.0",
			podCPU:         "",
		},
		"removing the CPU request cannot change the QoS class in place": {
			kubeletVersion: "v1.35.0",
			settingValue:   `{"v1":"0","v2":"12"}`,
			podCPU:         "200m",
		},
		"missing Longhorn node is skipped": {
			kubeletVersion: "v1.35.0",
			lhNodeMissing:  true,
			podCPU:         "200m",
		},
		"instance manager not running is skipped": {
			kubeletVersion: "v1.35.0",
			imState:        longhorn.InstanceManagerStateStarting,
			podCPU:         "200m",
		},
		"forbidden resize falls back to pod recreation": {
			kubeletVersion:     "v1.35.0",
			podCPU:             "200m",
			resizeErr:          apierrors.NewForbidden(corev1.Resource("pods"), TestInstanceManagerName, fmt.Errorf("cannot update resource pods/resize")),
			expectedResizedCPU: "480m",
			expectedEvent:      "Warning " + constant.EventReasonFailedResizing,
		},
		"API server without the resize subresource falls back to pod recreation": {
			kubeletVersion:     "v1.35.0",
			podCPU:             "200m",
			resizeErr:          apierrors.NewNotFound(corev1.Resource("pods/resize"), TestInstanceManagerName),
			expectedResizedCPU: "480m",
			expectedEvent:      "Warning " + constant.EventReasonFailedResizing,
		},
		"transient resize error is returned for retry": {
			kubeletVersion:     "v1.35.0",
			podCPU:             "200m",
			resizeErr:          apierrors.NewConflict(corev1.Resource("pods"), TestInstanceManagerName, fmt.Errorf("conflict")),
			expectedErr:        true,
			expectedResizedCPU: "480m",
		},
		"admission webhook denial falls back to pod recreation": {
			kubeletVersion:     "v1.35.0",
			podCPU:             "200m",
			resizeErr:          apierrors.NewBadRequest(`admission webhook "policy.example.com" denied the request`),
			expectedResizedCPU: "480m",
			expectedEvent:      "Warning " + constant.EventReasonFailedResizing,
		},
		"throttled resize is returned for retry": {
			kubeletVersion:     "v1.35.0",
			podCPU:             "200m",
			resizeErr:          apierrors.NewTooManyRequests("too many requests", 1),
			expectedErr:        true,
			expectedResizedCPU: "480m",
		},
		"server error is returned for retry": {
			kubeletVersion:     "v1.35.0",
			podCPU:             "200m",
			resizeErr:          apierrors.NewInternalError(fmt.Errorf("etcd unavailable")),
			expectedErr:        true,
			expectedResizedCPU: "480m",
		},
		"resize in progress does not block the pod handling": {
			kubeletVersion: "v1.35.0",
			podCPU:         "480m",
			podCondition:   &corev1.PodCondition{Type: corev1.PodResizeInProgress, Status: corev1.ConditionTrue},
		},
		"deferred resize does not block the pod handling": {
			kubeletVersion: "v1.35.0",
			podCPU:         "480m",
			podCondition: &corev1.PodCondition{Type: corev1.PodResizePending, Status: corev1.ConditionTrue,
				Reason: corev1.PodReasonDeferred, Message: "Node didn't have enough capacity"},
		},
		"resized pod needs no action": {
			kubeletVersion: "v1.35.0",
			podCPU:         "480m",
		},
	}

	for name, tc := range testCases {
		comment := Commentf("test case: %v", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		lhNodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil, comment)

		settingValue := tc.settingValue
		if settingValue == "" {
			settingValue = defaultSettingValue
		}
		c.Assert(sIndexer.Add(newSetting(string(types.SettingNameGuaranteedInstanceManagerCPU), settingValue)), IsNil, comment)
		c.Assert(kubeNodeIndexer.Add(newKubernetesNodeWithKubeletVersion(TestNode1, tc.kubeletVersion)), IsNil, comment)
		if !tc.lhNodeMissing {
			c.Assert(lhNodeIndexer.Add(newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")), IsNil, comment)
		}

		imState := tc.imState
		if imState == "" {
			imState = longhorn.InstanceManagerStateRunning
		}
		im := newInstanceManager(TestInstanceManagerName, imState, TestNode1, TestNode1, TestIP1, nil, nil, nil,
			longhorn.DataEngineTypeV1, TestInstanceManagerImage, false)
		c.Assert(imIndexer.Add(im), IsNil, comment)

		pod := newInstanceManagerPodWithCPURequest(im.Name, TestNode1, tc.podCPU, corev1.PodRunning, longhorn.DataEngineTypeV1)
		if tc.podCondition != nil {
			pod.Status.Conditions = append(pod.Status.Conditions, *tc.podCondition)
		}
		pod, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil, comment)

		resizedCPU := ""
		kubeClient.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() != "resize" {
				return false, nil, nil
			}
			resizedPod := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod)
			cpu := resizedPod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU]
			resizedCPU = cpu.String()
			if tc.resizeErr != nil {
				return true, nil, tc.resizeErr
			}
			return true, resizedPod, nil
		})

		result, err := imc.syncGuaranteedInstanceManagerCPU(im, pod)
		if tc.expectedErr {
			c.Assert(err, NotNil, comment)
		} else {
			c.Assert(err, IsNil, comment)
		}
		c.Assert(result, Equals, tc.expectedResult, comment)
		c.Assert(resizedCPU, Equals, tc.expectedResizedCPU, comment)

		// The cached pod must not be mutated by the resize request.
		cachedCPU := pod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU]
		if tc.podCPU != "" {
			c.Assert(cachedCPU.String(), Equals, tc.podCPU, comment)
		}

		events := drainFakeRecorderEvents(imc.eventRecorder.(*record.FakeRecorder))
		if tc.expectedEvent == "" {
			c.Assert(events, HasLen, 0, comment)
		} else {
			c.Assert(events, HasLen, 1, comment)
			c.Assert(strings.HasPrefix(events[0], tc.expectedEvent+" "), Equals, true, Commentf("test case: %v, event: %v", name, events[0]))
		}
	}
}

func newReplicaOnNodeForVolume(name, volumeName, nodeID string) *longhorn.Replica {
	labels := types.GetVolumeLabels(volumeName)
	labels[types.LonghornNodeKey] = nodeID

	return &longhorn.Replica{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: TestNamespace,
			Labels:    labels,
		},
		Spec: longhorn.ReplicaSpec{
			InstanceSpec: longhorn.InstanceSpec{
				NodeID:     nodeID,
				VolumeName: volumeName,
			},
			HealthyAt: getTestNow(),
		},
	}
}

func setReplicaState(replica *longhorn.Replica, state longhorn.InstanceState) {
	replica.Spec.DesireState = state
	replica.Status.CurrentState = state
}

func (s *TestSuite) TestCanDeleteInstanceManagerPDBWithStrictLocalReplica(c *C) {
	testCases := map[string]struct {
		drainPolicy     types.NodeDrainPolicy
		dataLocality    longhorn.DataLocality
		skipStrictLocal bool
		replicaRunning  bool
		expected        bool
	}{
		"block-for-eviction with strict-local replica": {
			drainPolicy:     types.NodeDrainPolicyBlockForEviction,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: true,
			expected:        true,
		},
		"block-for-eviction-if-contains-last-replica with strict-local replica": {
			drainPolicy:     types.NodeDrainPolicyBlockForEvictionIfContainsLastReplica,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: true,
			expected:        true,
		},
		"block-for-eviction with normal replica": {
			drainPolicy:     types.NodeDrainPolicyBlockForEviction,
			dataLocality:    longhorn.DataLocalityDisabled,
			skipStrictLocal: true,
			expected:        false,
		},
		"block-for-eviction-if-contains-last-replica with normal replica": {
			drainPolicy:     types.NodeDrainPolicyBlockForEvictionIfContainsLastReplica,
			dataLocality:    longhorn.DataLocalityDisabled,
			skipStrictLocal: true,
			expected:        false,
		},
		"block-if-contains-last-replica with strict-local replica": {
			drainPolicy:     types.NodeDrainPolicyBlockIfContainsLastReplica,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: true,
			expected:        true,
		},
		"block-if-contains-last-replica with normal replica": {
			drainPolicy:     types.NodeDrainPolicyBlockIfContainsLastReplica,
			dataLocality:    longhorn.DataLocalityDisabled,
			skipStrictLocal: true,
			expected:        false,
		},
		"block-for-eviction with running strict-local replica": {
			drainPolicy:     types.NodeDrainPolicyBlockForEviction,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: true,
			replicaRunning:  true,
			expected:        false,
		},
		"block-for-eviction-if-contains-last-replica with running strict-local replica": {
			drainPolicy:     types.NodeDrainPolicyBlockForEvictionIfContainsLastReplica,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: true,
			replicaRunning:  true,
			expected:        false,
		},
		"block-if-contains-last-replica with running strict-local replica": {
			drainPolicy:     types.NodeDrainPolicyBlockIfContainsLastReplica,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: true,
			replicaRunning:  true,
			expected:        false,
		},
		"allow-if-replica-is-stopped with running strict-local replica": {
			drainPolicy:     types.NodeDrainPolicyAllowIfReplicaIsStopped,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: true,
			replicaRunning:  true,
			expected:        false,
		},
		"allow-if-replica-is-stopped with stopped strict-local replica": {
			drainPolicy:     types.NodeDrainPolicyAllowIfReplicaIsStopped,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: true,
			expected:        true,
		},
		"always-allow with running strict-local replica": {
			drainPolicy:     types.NodeDrainPolicyAlwaysAllow,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: true,
			replicaRunning:  true,
			expected:        true,
		},
		"block-for-eviction with strict-local replica and skip disabled": {
			drainPolicy:     types.NodeDrainPolicyBlockForEviction,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: false,
			expected:        false,
		},
		"block-for-eviction-if-contains-last-replica with strict-local replica and skip disabled": {
			drainPolicy:     types.NodeDrainPolicyBlockForEvictionIfContainsLastReplica,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: false,
			expected:        false,
		},
		"block-if-contains-last-replica with strict-local replica and skip disabled": {
			drainPolicy:     types.NodeDrainPolicyBlockIfContainsLastReplica,
			dataLocality:    longhorn.DataLocalityStrictLocal,
			skipStrictLocal: false,
			expected:        false,
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
		rIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Spec.Unschedulable = true
		kubeNode, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = kubeNodeIndexer.Add(kubeNode)
		c.Assert(err, IsNil)

		drainPolicySetting := newSetting(string(types.SettingNameNodeDrainPolicy), string(tc.drainPolicy))
		drainPolicySetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), drainPolicySetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(drainPolicySetting)
		c.Assert(err, IsNil)

		skipSetting := newSetting(string(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain), strconv.FormatBool(tc.skipStrictLocal))
		skipSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), skipSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(skipSetting)
		c.Assert(err, IsNil)

		volume := newVolumeWithDataLocality(TestVolumeName, tc.dataLocality)
		volume, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = vIndexer.Add(volume)
		c.Assert(err, IsNil)

		replica := newReplicaOnNodeForVolume(TestReplicaName, volume.Name, TestNode1)
		if tc.replicaRunning {
			setReplicaState(replica, longhorn.InstanceStateRunning)
		} else {
			setReplicaState(replica, longhorn.InstanceStateStopped)
		}
		replica, err = lhClient.LonghornV1beta2().Replicas(TestNamespace).Create(context.TODO(), replica, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = rIndexer.Add(replica)
		c.Assert(err, IsNil)

		// No engine instance and no PDB: every volume is detached and no replica is protected elsewhere.
		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestNode1,
			TestNode1,
			TestIP1,
			nil,
			nil,
			map[string]longhorn.InstanceProcess{TestReplicaName: {}},
			longhorn.DataEngineTypeV1,
			TestInstanceManagerImage,
			false,
		)
		im, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)

		canDelete, _, err := imc.canDeleteInstanceManagerPDB(im, true)
		c.Assert(err, IsNil)
		c.Assert(canDelete, Equals, tc.expected)
	}
}

// With Cluster Autoscaler enabled, the PDB of a schedulable node is what keeps the node holding the only copy.
func (s *TestSuite) TestCanDeleteInstanceManagerPDBWithStrictLocalReplicaOnSchedulableNode(c *C) {
	testCases := map[string]struct {
		drainPolicy types.NodeDrainPolicy
	}{
		"block-for-eviction": {
			drainPolicy: types.NodeDrainPolicyBlockForEviction,
		},
		"block-for-eviction-if-contains-last-replica": {
			drainPolicy: types.NodeDrainPolicyBlockForEvictionIfContainsLastReplica,
		},
		"block-if-contains-last-replica": {
			drainPolicy: types.NodeDrainPolicyBlockIfContainsLastReplica,
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
		rIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = kubeNodeIndexer.Add(kubeNode)
		c.Assert(err, IsNil)

		drainPolicySetting := newSetting(string(types.SettingNameNodeDrainPolicy), string(tc.drainPolicy))
		drainPolicySetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), drainPolicySetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(drainPolicySetting)
		c.Assert(err, IsNil)

		imImageSetting := newDefaultInstanceManagerImageSetting()
		imImageSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), imImageSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(imImageSetting)
		c.Assert(err, IsNil)

		skipSetting := newSetting(string(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain), "true")
		skipSetting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), skipSetting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(skipSetting)
		c.Assert(err, IsNil)

		volume := newVolumeWithDataLocality(TestVolumeName, longhorn.DataLocalityStrictLocal)
		volume, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = vIndexer.Add(volume)
		c.Assert(err, IsNil)

		replica := newReplicaOnNodeForVolume(TestReplicaName, volume.Name, TestNode1)
		setReplicaState(replica, longhorn.InstanceStateStopped)
		replica, err = lhClient.LonghornV1beta2().Replicas(TestNamespace).Create(context.TODO(), replica, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = rIndexer.Add(replica)
		c.Assert(err, IsNil)

		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestNode1,
			TestNode1,
			TestIP1,
			nil,
			nil,
			map[string]longhorn.InstanceProcess{TestReplicaName: {}},
			longhorn.DataEngineTypeV1,
			TestInstanceManagerImage,
			false,
		)
		im, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)

		canDelete, _, err := imc.canDeleteInstanceManagerPDB(im, false)
		c.Assert(err, IsNil)
		c.Assert(canDelete, Equals, false)
	}
}

func (s *TestSuite) TestSyncInstanceManagerPDBRecordsStrictLocalEvictionSkipped(c *C) {
	testCases := map[string]struct {
		drainPolicy     types.NodeDrainPolicy
		skipStrictLocal bool
		replicaRunning  bool
		expectDeleted   bool
		expectEvent     bool
	}{
		"skip enabled": {
			skipStrictLocal: true,
			expectDeleted:   true,
			expectEvent:     true,
		},
		"skip disabled": {
			skipStrictLocal: false,
			expectDeleted:   false,
		},
		"skip enabled with block-if-contains-last-replica": {
			drainPolicy:     types.NodeDrainPolicyBlockIfContainsLastReplica,
			skipStrictLocal: true,
			expectDeleted:   true,
			expectEvent:     true,
		},
		"skip enabled with running replica": {
			skipStrictLocal: true,
			replicaRunning:  true,
			expectDeleted:   false,
		},
		"skip enabled with always-allow": {
			drainPolicy:     types.NodeDrainPolicyAlwaysAllow,
			skipStrictLocal: true,
			expectDeleted:   true,
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
		rIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		pdbIndexer := informerFactories.KubeNamespaceFilteredInformerFactory.Policy().V1().PodDisruptionBudgets().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)
		fakeRecorder := imc.eventRecorder.(*record.FakeRecorder)

		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Spec.Unschedulable = true
		kubeNode, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = kubeNodeIndexer.Add(kubeNode)
		c.Assert(err, IsNil)

		drainPolicy := tc.drainPolicy
		if drainPolicy == "" {
			drainPolicy = types.NodeDrainPolicyBlockForEviction
		}
		for _, setting := range []*longhorn.Setting{
			newSetting(string(types.SettingNameNodeDrainPolicy), string(drainPolicy)),
			newSetting(string(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain), strconv.FormatBool(tc.skipStrictLocal)),
		} {
			setting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Add(setting)
			c.Assert(err, IsNil)
		}

		volume := newVolumeWithDataLocality(TestVolumeName, longhorn.DataLocalityStrictLocal)
		volume, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = vIndexer.Add(volume)
		c.Assert(err, IsNil)

		replica := newReplicaOnNodeForVolume(TestReplicaName, volume.Name, TestNode1)
		if tc.replicaRunning {
			setReplicaState(replica, longhorn.InstanceStateRunning)
		} else {
			setReplicaState(replica, longhorn.InstanceStateStopped)
		}
		replica, err = lhClient.LonghornV1beta2().Replicas(TestNamespace).Create(context.TODO(), replica, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = rIndexer.Add(replica)
		c.Assert(err, IsNil)

		im := newInstanceManager(
			TestInstanceManagerName,
			longhorn.InstanceManagerStateRunning,
			TestNode1,
			TestNode1,
			TestIP1,
			nil,
			nil,
			map[string]longhorn.InstanceProcess{TestReplicaName: {}},
			longhorn.DataEngineTypeV1,
			TestInstanceManagerImage,
			false,
		)
		im, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)

		pdb := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{
				Name:      types.GetPDBName(im),
				Namespace: TestNamespace,
			},
		}
		pdb, err = kubeClient.PolicyV1().PodDisruptionBudgets(TestNamespace).Create(context.TODO(), pdb, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = pdbIndexer.Add(pdb)
		c.Assert(err, IsNil)

		err = imc.syncInstanceManagerPDB(im)
		c.Assert(err, IsNil)

		_, err = kubeClient.PolicyV1().PodDisruptionBudgets(TestNamespace).Get(context.TODO(), pdb.Name, metav1.GetOptions{})
		c.Assert(apierrors.IsNotFound(err), Equals, tc.expectDeleted)

		events := []string{}
		for len(fakeRecorder.Events) > 0 {
			events = append(events, <-fakeRecorder.Events)
		}
		if tc.expectEvent {
			c.Assert(events, HasLen, 1)
			c.Assert(strings.HasPrefix(events[0], corev1.EventTypeWarning+" "+constant.EventReasonEvictionSkipped+" "), Equals, true)
			c.Assert(strings.Contains(events[0], volume.Name), Equals, true)
		} else {
			c.Assert(events, HasLen, 0)
		}
	}
}

func (s *TestSuite) TestSyncStatusWithPodChecksStorageNetworkAttachment(c *C) {
	const (
		storageNetwork = "kube-system/storage-network"
		otherNetwork   = "kube-system/other-network"
	)
	networksAnnotation := string(types.CNIAnnotationNetworks)
	networkStatusAnnotation := string(types.CNIAnnotationNetworkStatus)
	deprecatedNetworkStatusAnnotation := string(types.CNIAnnotationNetworksStatus)

	requested := types.CreateCniAnnotation(types.CniNetwork{Name: storageNetwork, Interface: types.StorageNetworkInterface})
	attached := fmt.Sprintf(`[{"name":"cbr0","interface":"eth0","ips":["%s"]},{"name":"%s","interface":"%s","ips":["192.168.1.10"]}]`,
		TestIP1, storageNetwork, types.StorageNetworkInterface)
	attachedToOtherNetwork := fmt.Sprintf(`[{"name":"%s","interface":"%s","ips":["192.168.1.10"]}]`, otherNetwork, types.StorageNetworkInterface)

	runningInstance := map[string]longhorn.InstanceProcess{
		"instance": {Status: longhorn.InstanceProcessStatus{State: longhorn.InstanceStateRunning}},
	}

	testCases := map[string]struct {
		storageNetworkSetting string
		podAnnotations        map[string]string
		podAbsent             bool
		podNotReady           bool
		replicas              map[string]longhorn.InstanceProcess
		shards                map[string]longhorn.InstanceProcess
		engineFrontends       map[string]longhorn.InstanceProcess
		upgradeInProgress     bool
		previousCondition     longhorn.ConditionStatus

		expectedState     longhorn.InstanceManagerState
		expectedPodReady  longhorn.ConditionStatus
		expectedCondition longhorn.ConditionStatus // ConditionStatusUnknown means the condition is absent.
		expectedEvents    int
	}{
		"storage network is not configured": {
			expectedState:     longhorn.InstanceManagerStateRunning,
			expectedPodReady:  longhorn.ConditionStatusTrue,
			expectedCondition: longhorn.ConditionStatusUnknown,
		},
		"pod has an IP on the storage network": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested, networkStatusAnnotation: attached},
			expectedState:         longhorn.InstanceManagerStateRunning,
			expectedPodReady:      longhorn.ConditionStatusTrue,
			expectedCondition:     longhorn.ConditionStatusTrue,
		},
		"pod reports the IP in the deprecated annotation": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested, deprecatedNetworkStatusAnnotation: attached},
			expectedState:         longhorn.InstanceManagerStateRunning,
			expectedPodReady:      longhorn.ConditionStatusTrue,
			expectedCondition:     longhorn.ConditionStatusTrue,
		},
		"pod without the network status is replaced": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested},
			expectedState:         longhorn.InstanceManagerStateError,
			expectedPodReady:      longhorn.ConditionStatusFalse,
			expectedCondition:     longhorn.ConditionStatusFalse,
			expectedEvents:        1,
		},
		"pod attached to another network is replaced": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested, networkStatusAnnotation: attachedToOtherNetwork},
			expectedState:         longhorn.InstanceManagerStateError,
			expectedPodReady:      longhorn.ConditionStatusFalse,
			expectedCondition:     longhorn.ConditionStatusFalse,
			expectedEvents:        1,
		},
		"pod with a malformed network status is replaced": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested, networkStatusAnnotation: "not-json"},
			expectedState:         longhorn.InstanceManagerStateError,
			expectedPodReady:      longhorn.ConditionStatusFalse,
			expectedCondition:     longhorn.ConditionStatusFalse,
			expectedEvents:        1,
		},
		"pod with a running replica is kept": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested},
			replicas:              runningInstance,
			expectedState:         longhorn.InstanceManagerStateRunning,
			expectedPodReady:      longhorn.ConditionStatusTrue,
			expectedCondition:     longhorn.ConditionStatusFalse,
			expectedEvents:        1,
		},
		"pod with a running shard is kept": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested},
			shards:                runningInstance,
			expectedState:         longhorn.InstanceManagerStateRunning,
			expectedPodReady:      longhorn.ConditionStatusTrue,
			expectedCondition:     longhorn.ConditionStatusFalse,
			expectedEvents:        1,
		},
		"pod with only an engine frontend is kept during an upgrade": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested},
			engineFrontends:       runningInstance,
			upgradeInProgress:     true,
			expectedState:         longhorn.InstanceManagerStateRunning,
			expectedPodReady:      longhorn.ConditionStatusTrue,
			expectedCondition:     longhorn.ConditionStatusFalse,
			expectedEvents:        1,
		},
		"pod without instances is replaced during an upgrade": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested},
			upgradeInProgress:     true,
			expectedState:         longhorn.InstanceManagerStateUpgrading,
			expectedPodReady:      longhorn.ConditionStatusFalse,
			expectedCondition:     longhorn.ConditionStatusFalse,
			expectedEvents:        1,
		},
		"pod with only an engine frontend is kept outside an upgrade": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested},
			engineFrontends:       runningInstance,
			expectedState:         longhorn.InstanceManagerStateRunning,
			expectedPodReady:      longhorn.ConditionStatusTrue,
			expectedCondition:     longhorn.ConditionStatusFalse,
			expectedEvents:        1,
		},
		"pod with only a suspended engine frontend is kept outside an upgrade": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested},
			engineFrontends: map[string]longhorn.InstanceProcess{
				"instance": {Status: longhorn.InstanceProcessStatus{State: longhorn.InstanceStateSuspended}},
			},
			expectedState:     longhorn.InstanceManagerStateRunning,
			expectedPodReady:  longhorn.ConditionStatusTrue,
			expectedCondition: longhorn.ConditionStatusFalse,
			expectedEvents:    1,
		},
		"pod that did not request the configured network is left to the setting sync": {
			storageNetworkSetting: storageNetwork,
			expectedState:         longhorn.InstanceManagerStateRunning,
			expectedPodReady:      longhorn.ConditionStatusTrue,
			expectedCondition:     longhorn.ConditionStatusUnknown,
		},
		"condition of the previous pod is dropped while the pod is not ready": {
			storageNetworkSetting: storageNetwork,
			podAnnotations:        map[string]string{networksAnnotation: requested},
			podNotReady:           true,
			previousCondition:     longhorn.ConditionStatusFalse,
			expectedState:         longhorn.InstanceManagerStateStarting,
			expectedPodReady:      longhorn.ConditionStatusFalse,
			expectedCondition:     longhorn.ConditionStatusUnknown,
		},
		"condition of the previous pod is dropped when the pod is gone": {
			storageNetworkSetting: storageNetwork,
			podAbsent:             true,
			previousCondition:     longhorn.ConditionStatusFalse,
			expectedState:         longhorn.InstanceManagerStateError,
			expectedPodReady:      longhorn.ConditionStatusFalse,
			expectedCondition:     longhorn.ConditionStatusUnknown,
		},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		c.Assert(sIndexer.Add(newSetting(string(types.SettingNameStorageNetwork), tc.storageNetworkSetting)), IsNil)

		im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1,
			nil, tc.engineFrontends, tc.replicas, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		im.Status.InstanceShards = tc.shards
		if tc.previousCondition != "" {
			im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeStorageNetworkAttached,
				tc.previousCondition, longhorn.InstanceManagerConditionReasonNetworkAttachmentFailed, "")
		}

		if tc.upgradeInProgress {
			imu := newInstanceManagerUpgrade("imu-test", TestNode1, im.Spec.Image, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
			c.Assert(imuIndexer.Add(imu), IsNil)
		}

		pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
		pod.Annotations = tc.podAnnotations
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "instance-manager", Ready: !tc.podNotReady}}
		if !tc.podAbsent {
			c.Assert(pIndexer.Add(pod), IsNil)
		}

		// The second sync must not report the same pod again.
		for range 2 {
			err = imc.syncStatusWithPod(im)
			c.Assert(err, IsNil, Commentf("test case: %v", name))
		}

		c.Assert(im.Status.CurrentState, Equals, tc.expectedState, Commentf("test case: %v", name))
		podReady := types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady)
		c.Assert(podReady.Status, Equals, tc.expectedPodReady, Commentf("test case: %v", name))
		condition := types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeStorageNetworkAttached)
		c.Assert(condition.Status, Equals, tc.expectedCondition, Commentf("test case: %v", name))

		events := drainFakeRecorderEvents(imc.eventRecorder.(*record.FakeRecorder))
		c.Assert(events, HasLen, tc.expectedEvents, Commentf("test case: %v, events: %v", name, events))
		for _, event := range events {
			c.Assert(strings.Contains(event, longhorn.InstanceManagerConditionReasonNetworkAttachmentFailed), Equals, true,
				Commentf("test case: %v, event: %v", name, event))
		}
	}
}

func (s *TestSuite) TestHandlePodReplacesPodWithoutStorageNetworkDuringLiveUpgrade(c *C) {
	testCases := map[string]struct {
		storageNetworkAttached longhorn.ConditionStatus
		expectPodDeleted       bool
	}{
		"pod without the storage network is deleted": {
			storageNetworkAttached: longhorn.ConditionStatusFalse,
			expectPodDeleted:       true,
		},
		"pod is kept while the upgrade is in progress": {},
	}

	for name, tc := range testCases {
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
		kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		lhNodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		createDangerZoneSettingsForV2(c, lhClient, sIndexer)

		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(kubeNodeIndexer.Add(kubeNode), IsNil)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		_, err = lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), lhNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(lhNodeIndexer.Add(lhNode), IsNil)

		im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateUpgrading, TestNode1, TestNode1, TestIP1,
			nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
		if tc.storageNetworkAttached != "" {
			im.Status.Conditions = types.SetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeStorageNetworkAttached,
				tc.storageNetworkAttached, longhorn.InstanceManagerConditionReasonNetworkAttachmentFailed, "")
		}
		_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(imIndexer.Add(im), IsNil)

		imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
		_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(imuIndexer.Add(imu), IsNil)

		pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
		pod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestExtraInstanceManagerImage}}
		_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(pIndexer.Add(pod), IsNil)

		err = imc.handlePod(im)
		c.Assert(err, IsNil, Commentf("test case: %v", name))

		// handlePod creates the replacement in the same call, so check the delete request itself.
		podDeleted := false
		for _, action := range kubeClient.Actions() {
			if action.Matches("delete", "pods") {
				podDeleted = true
			}
		}
		c.Assert(podDeleted, Equals, tc.expectPodDeleted, Commentf("test case: %v", name))
	}
}

func newInstanceManagerIPFamilyOptionController(t *testing.T, family string) *InstanceManagerController {
	t.Helper()
	kubeClient := fake.NewSimpleClientset()
	lhClient := lhfake.NewClientset()
	extensionsClient := apiextensionsfake.NewSimpleClientset()
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	require.NoError(t, ds.SettingInformer.GetStore().Add(newSetting(string(types.SettingNameDataPlaneIPFamily), family)))
	require.NoError(t, ds.SettingInformer.GetStore().Add(newSetting(string(types.SettingNameV1DataEngine), "true")))
	return &InstanceManagerController{
		baseController:              &baseController{logger: logrus.New().WithField("test", "ip-family")},
		namespace:                   TestNamespace,
		kubeClient:                  kubeClient,
		ds:                          ds,
		instanceManagerMonitorMutex: &sync.Mutex{},
		instanceManagerMonitorMap:   map[string]chan struct{}{},
	}
}

func newInstanceManagerIPFamilyOptionPod(name string, family string) *corev1.Pod {
	args := appendIPFamilyArgs([]string{"instance-manager", "--debug", "daemon"}, family)
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: TestNamespace}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "instance-manager", Args: args}}}, Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "2001:db8::10", PodIPs: []corev1.PodIP{{IP: "2001:db8::10"}}, ContainerStatuses: []corev1.ContainerStatus{{Name: "instance-manager", Ready: true}}}}
}

func newIPFamilyConditionFixture(t *testing.T) (*InstanceManagerController, *longhorn.InstanceManager, *corev1.Pod) {
	t.Helper()
	imc := newInstanceManagerIPFamilyOptionController(t, types.DataPlaneIPFamilyIPv6)
	for name := range types.GetDangerZoneSettings() {
		if name == types.SettingNameDataPlaneIPFamily {
			continue
		}
		definition, ok := types.GetSettingDefinition(name)
		require.True(t, ok)
		require.NoError(t, imc.ds.SettingInformer.GetStore().Update(newSetting(string(name), definition.Default)))
	}
	node := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	node.Status.Allocatable = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}
	require.NoError(t, imc.ds.KubeNodeInformer.GetStore().Add(node))
	require.NoError(t, imc.ds.NodeInformer.GetStore().Add(newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")))
	im := &longhorn.InstanceManager{ObjectMeta: metav1.ObjectMeta{Name: TestInstanceManagerName, Namespace: TestNamespace}, Spec: longhorn.InstanceManagerSpec{NodeID: TestNode1, Image: TestInstanceManagerImage, DataEngine: longhorn.DataEngineTypeV1}, Status: longhorn.InstanceManagerStatus{CurrentState: longhorn.InstanceManagerStateRunning}}
	require.NoError(t, imc.ds.InstanceManagerInformer.GetStore().Add(im))
	tolerations, err := imc.ds.GetSettingTaintToleration()
	require.NoError(t, err)
	pod, err := imc.createInstanceManagerPodSpec(im, tolerations, "", nil, longhorn.DataEngineTypeV1)
	require.NoError(t, err)
	pod.Status = newInstanceManagerIPFamilyOptionPod(im.Name, types.DataPlaneIPFamilyIPv6).Status
	require.NoError(t, imc.ds.PodInformer.GetStore().Add(pod))
	_, err = imc.kubeClient.CoreV1().Pods(TestNamespace).Create(t.Context(), pod, metav1.CreateOptions{})
	require.NoError(t, err)
	require.NoError(t, imc.syncStatusWithPod(im))
	synced, _, _, _, err := imc.areDangerZoneSettingsSyncedToIMPod(im)
	require.NoError(t, err)
	require.True(t, synced)
	return imc, im, pod
}

func markIPFamilyConditionFixturePod(t *testing.T, imc *InstanceManagerController, pod *corev1.Pod) {
	t.Helper()
	imc.controllerID = TestNode1
	imc.backoff = newBackoff(t.Context())
	pod.UID = "ipv6-pod"
	require.NoError(t, imc.ds.PodInformer.GetStore().Update(pod))
	_, err := imc.kubeClient.CoreV1().Pods(TestNamespace).Update(t.Context(), pod, metav1.UpdateOptions{})
	require.NoError(t, err)
}

func TestSyncStatusWithPod(t *testing.T) {
	t.Run("selects the IP by family", func(t *testing.T) {
		imc, im, pod := newIPFamilyConditionFixture(t)
		pod.Status.PodIP = "192.0.2.20"
		pod.Status.PodIPs = []corev1.PodIP{{IP: pod.Status.PodIP}, {IP: "2001:db8::10"}}
		im.Status.IPFamily = types.DataPlaneIPFamilyIPv4
		im.Status.IP = "192.0.2.10"
		require.NoError(t, imc.syncStatusWithPod(im))
		require.Equal(t, types.DataPlaneIPFamilyIPv6, im.Status.IPFamily)
		require.Equal(t, "2001:db8::10", im.Status.IP)

		pod.Status.PodIPs = []corev1.PodIP{{IP: pod.Status.PodIP}}
		require.NoError(t, imc.syncStatusWithPod(im))
		require.Equal(t, pod.Status.PodIP, im.Status.IP)
	})
	t.Run("refreshes the option while pending", func(t *testing.T) {
		imc := newInstanceManagerIPFamilyOptionController(t, types.DataPlaneIPFamilyIPv6)
		pod := newInstanceManagerIPFamilyOptionPod(TestInstanceManagerName, types.DataPlaneIPFamilyIPv6)
		pod.Status.Phase = corev1.PodPending
		require.NoError(t, imc.ds.PodInformer.GetStore().Add(pod))
		oldFamily := types.DataPlaneIPFamilyIPv4
		im := &longhorn.InstanceManager{ObjectMeta: metav1.ObjectMeta{Name: TestInstanceManagerName, Namespace: TestNamespace}, Status: longhorn.InstanceManagerStatus{CurrentState: longhorn.InstanceManagerStateStarting, IPFamily: oldFamily, IP: "192.0.2.10"}}
		require.NoError(t, imc.syncStatusWithPod(im))
		require.Equal(t, longhorn.InstanceManagerStateStarting, im.Status.CurrentState)
		require.Equal(t, types.DataPlaneIPFamilyIPv6, im.Status.IPFamily)
		require.Equal(t, "192.0.2.10", im.Status.IP)
	})
	t.Run("missing pod clears stale option", func(t *testing.T) {
		imc := newInstanceManagerIPFamilyOptionController(t, types.DataPlaneIPFamilyIPv6)
		im := &longhorn.InstanceManager{ObjectMeta: metav1.ObjectMeta{Name: TestInstanceManagerName, Namespace: TestNamespace}, Status: longhorn.InstanceManagerStatus{CurrentState: longhorn.InstanceManagerStateRunning, IPFamily: types.DataPlaneIPFamilyIPv4}}
		require.NoError(t, imc.syncStatusWithPod(im))
		require.Empty(t, im.Status.IPFamily)
	})
}

func TestHandlePod(t *testing.T) {
	t.Run("IP family mismatch reports setting not synced and recreates the pod", func(t *testing.T) {
		imc, im, pod := newIPFamilyConditionFixture(t)
		markIPFamilyConditionFixturePod(t, imc, pod)
		require.NoError(t, imc.ds.SettingInformer.GetStore().Update(newSetting(string(types.SettingNameDataPlaneIPFamily), types.DataPlaneIPFamilyIPv4)))

		require.NoError(t, imc.handlePod(im))
		condition := types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeSettingSynced)
		require.Equal(t, longhorn.ConditionStatusFalse, condition.Status)
		require.Equal(t, longhorn.InstanceManagerConditionReasonSettingNotSynced, condition.Reason)
		require.Contains(t, condition.Message, string(types.SettingNameDataPlaneIPFamily))
		recreatedPod, err := imc.kubeClient.CoreV1().Pods(TestNamespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.NotEqual(t, pod.UID, recreatedPod.UID)
		require.Equal(t, types.DataPlaneIPFamilyIPv4, getIPFamilyFromPod(recreatedPod, instanceManagerContainerName))
	})
	t.Run("IP family match reports setting synced and keeps the pod", func(t *testing.T) {
		imc, im, pod := newIPFamilyConditionFixture(t)
		markIPFamilyConditionFixturePod(t, imc, pod)

		require.NoError(t, imc.handlePod(im))
		condition := types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypeSettingSynced)
		require.Equal(t, longhorn.ConditionStatusTrue, condition.Status)
		keptPod, err := imc.kubeClient.CoreV1().Pods(TestNamespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.Equal(t, pod.UID, keptPod.UID)
	})
}

func TestIsSettingDataPlaneIPFamilySynced(t *testing.T) {
	for _, tc := range []struct {
		name       string
		setting    string
		podArgs    []string
		dataEngine longhorn.DataEngineType
		expected   bool
	}{
		{name: "local pod without family and ipv6 setting", setting: "ipv6", podArgs: []string{"daemon", "--local-data-engine-enabled"}, dataEngine: longhorn.DataEngineTypeLocal, expected: true},
		{name: "pod without family and ipv4 setting", setting: "ipv4", podArgs: []string{"daemon"}, expected: false},
		{name: "pod without family and default setting", setting: types.DataPlaneIPFamilyDefault, podArgs: []string{"daemon"}, expected: true},
		{name: "ipv6 pod and default setting", setting: types.DataPlaneIPFamilyDefault, podArgs: []string{"daemon", "--ip-family", "ipv6"}, expected: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			imc := newInstanceManagerIPFamilyOptionController(t, tc.setting)
			im := &longhorn.InstanceManager{ObjectMeta: metav1.ObjectMeta{Name: TestInstanceManagerName, Namespace: TestNamespace}, Spec: longhorn.InstanceManagerSpec{DataEngine: tc.dataEngine}}
			pod := newInstanceManagerIPFamilyOptionPod(im.Name, "")
			pod.Spec.Containers[0].Args = tc.podArgs
			setting := newSetting(string(types.SettingNameDataPlaneIPFamily), tc.setting)
			require.Equal(t, tc.expected, imc.isSettingDataPlaneIPFamilySynced(setting, im, pod))
		})
	}
}

func TestCreateInstanceManagerPodSpec(t *testing.T) {
	for _, tc := range []struct {
		name          string
		dataEngine    longhorn.DataEngineType
		wantFamily    string
		wantLocalFlag bool
		initiatorOnly bool
	}{
		{name: "v1 pod gets the ipv6 family", dataEngine: longhorn.DataEngineTypeV1, wantFamily: types.DataPlaneIPFamilyIPv6, wantLocalFlag: false},
		{name: "v2 pod gets the ipv6 family", dataEngine: longhorn.DataEngineTypeV2, wantFamily: types.DataPlaneIPFamilyIPv6, wantLocalFlag: false},
		{name: "v2 initiator-only pod gets the ipv6 family", dataEngine: longhorn.DataEngineTypeV2, wantFamily: types.DataPlaneIPFamilyIPv6, wantLocalFlag: false, initiatorOnly: true},
		{name: "local pod gets no family with the ipv6 setting", dataEngine: longhorn.DataEngineTypeLocal, wantFamily: "", wantLocalFlag: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			imc, im, _ := newIPFamilyConditionFixture(t)
			require.NoError(t, imc.ds.SettingInformer.GetStore().Update(newSetting(string(types.SettingNameLocalDataEngine), "true")))
			require.NoError(t, imc.ds.SettingInformer.GetStore().Update(newSetting(string(types.SettingNameV2DataEngine), "true")))
			im = im.DeepCopy()
			im.Spec.DataEngine = tc.dataEngine
			im.Spec.DataEngineSpec.V2.InitiatorOnly = tc.initiatorOnly
			require.NoError(t, imc.ds.InstanceManagerInformer.GetStore().Update(im.DeepCopy()))
			tolerations, err := imc.ds.GetSettingTaintToleration()
			require.NoError(t, err)

			pod, err := imc.createInstanceManagerPodSpec(im, tolerations, "", nil, tc.dataEngine)
			require.NoError(t, err)
			require.Equal(t, tc.wantFamily, getIPFamilyFromPod(pod, instanceManagerContainerName))
			require.Equal(t, tc.wantLocalFlag, slices.Contains(pod.Spec.Containers[0].Args, "--local-data-engine-enabled"))
			require.Equal(t, tc.initiatorOnly, slices.Contains(pod.Spec.Containers[0].Args, instanceManagerInitiatorOnlyArg))
		})
	}
}
