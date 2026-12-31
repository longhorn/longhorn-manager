package controller

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	. "gopkg.in/check.v1"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"
	fake "k8s.io/client-go/kubernetes/fake"

	lhtypes "github.com/longhorn/go-common-libs/types"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/scheduler"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	monitor "github.com/longhorn/longhorn-manager/controller/monitor"
	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

const (
	eventRecorderBufferSize = 100
)

var (
	MountPropagationBidirectional = corev1.MountPropagationBidirectional

	DefaultOrphanTestNode1 = newOrphan(
		longhorn.OrphanSpec{
			NodeID: TestNode1,
			Type:   longhorn.OrphanTypeReplicaData,
			Parameters: map[string]string{
				longhorn.OrphanDataName: monitor.TestOrphanedReplicaDirectoryName,
				longhorn.OrphanDiskName: TestDiskID1,
				longhorn.OrphanDiskUUID: TestDiskID1,
				longhorn.OrphanDiskPath: TestDefaultDataPath,
			},
		},
		longhorn.OrphanStatus{
			OwnerID: TestNode1,
		},
	)

	DefaultInstanceManagerTestNode1 = newInstanceManager(
		TestInstanceManagerName,
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1, TestNode1, TestIP1,
		map[string]longhorn.InstanceProcess{},
		map[string]longhorn.InstanceProcess{},
		map[string]longhorn.InstanceProcess{},
		longhorn.DataEngineTypeV1,
		TestInstanceManagerImage,
		false,
	)
)

// This data type contains all necessary fixtures for the test, like the mock
// API clients
type NodeControllerSuite struct {
	kubeClient       *fake.Clientset
	lhClient         *lhfake.Clientset
	extensionsClient *apiextensionsfake.Clientset

	informerFactories *util.InformerFactories

	lhNodeIndexer                          cache.Indexer
	lhVolumeIndexer                        cache.Indexer
	lhReplicaIndexer                       cache.Indexer
	lhSettingsIndexer                      cache.Indexer
	lhInstanceManagerIndexer               cache.Indexer
	lhInstanceManagerUpgradeIndexer        cache.Indexer
	lhInstanceManagerUpgradeControlIndexer cache.Indexer
	lhOrphanIndexer                        cache.Indexer

	podIndexer  cache.Indexer
	nodeIndexer cache.Indexer

	eventRecorder *record.FakeRecorder

	controller *NodeController
}

// This data type contains resource that exist in the cluster environment, like
// nodes and pods
type NodeControllerFixture struct {
	lhNodes                          map[string]*longhorn.Node
	lhVolumes                        []*longhorn.Volume
	lhReplicas                       []*longhorn.Replica
	lhSettings                       map[string]*longhorn.Setting
	lhInstanceManagers               map[string]*longhorn.InstanceManager
	lhInstanceManagerUpgrades        map[string]*longhorn.InstanceManagerUpgrade
	lhInstanceManagerUpgradeControls map[string]*longhorn.InstanceManagerUpgradeControl
	lhOrphans                        map[string]*longhorn.Orphan
	pods                             map[string]*corev1.Pod
	nodes                            map[string]*corev1.Node
}

// This data type contains expected results in the form of resources. Each test
// will set up fixtures, input resources and expected results. Then it will
// initialize the mock API with initTest, execute a function of the controller
// and finally execute a set of assertions, which compare the actual contents of
// the mock API to the expected results
type NodeControllerExpectation struct {
	nodeStatus       map[string]*longhorn.NodeStatus
	instanceManagers map[string]*longhorn.InstanceManager
	orphans          map[string]*longhorn.Orphan
	events           map[string]*corev1.Event
}

var _ = Suite(&NodeControllerSuite{})

// This is setting up the NodeControllerSuite datastructure as a fixture. It is
// executed once before each test
func (s *NodeControllerSuite) SetUpTest(c *C) {
	s.kubeClient = fake.NewSimpleClientset()                    // nolint: staticcheck
	s.lhClient = lhfake.NewSimpleClientset()                    // nolint: staticcheck
	s.extensionsClient = apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	s.informerFactories = util.NewInformerFactories(TestNamespace, s.kubeClient, s.lhClient, controller.NoResyncPeriodFunc())

	s.lhNodeIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	s.lhVolumeIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	s.lhReplicaIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
	s.lhSettingsIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	s.lhInstanceManagerIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	s.lhInstanceManagerUpgradeIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	s.lhInstanceManagerUpgradeControlIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgradeControls().Informer().GetIndexer()
	s.lhOrphanIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().Orphans().Informer().GetIndexer()

	s.podIndexer = s.informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	s.nodeIndexer = s.informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

	s.eventRecorder = record.NewFakeRecorder(eventRecorderBufferSize)

	var err error
	s.controller, err = newTestNodeController(s.lhClient, s.kubeClient, s.extensionsClient, s.informerFactories, s.eventRecorder, TestNode1)
	c.Assert(err, IsNil)
}

func (s *NodeControllerSuite) TestManagerPodUp(c *C) {
	var err error

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}
	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
				},
			},
			TestNode2: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
				},
			},
		},
		orphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
	}

	s.checkOrphans(c, expectation)
}

func (s *NodeControllerSuite) TestManagerPodDown(c *C) {
	var err error

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodFailed, TestDaemon1, TestNamespace, TestNode1, TestIP1, nil),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, nil),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusFalse, longhorn.NodeConditionReasonManagerPodDown),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusFalse, longhorn.NodeConditionReasonNoMountPropagationSupport),
				},
			},
			TestNode2: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
				},
			},
		},
		orphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
	}

	s.checkOrphans(c, expectation)
}

func (s *NodeControllerSuite) TestKubeNodeDown(c *C) {
	var err error

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusFalse, longhorn.NodeConditionReasonKubernetesNodeNotReady),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
				},
			},
			TestNode2: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
				},
			},
		},
		orphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
	}

	s.checkOrphans(c, expectation)
}

func (s *NodeControllerSuite) TestKubeNodePressure(c *C) {
	var err error

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusFalse, longhorn.NodeConditionReasonKubernetesNodePressure),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
				},
			},
			TestNode2: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
				},
			},
		},
		orphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
	}

	s.checkOrphans(c, expectation)
}

func (s *NodeControllerSuite) TestUpdateDiskStatus(c *C) {
	var err error

	node1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node1.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			StorageScheduled:    0,
			StorageAvailable:    0,
			Type:                longhorn.DiskTypeFilesystem,
			FSType:              TestDiskPathFSType,
			DiskPath:            TestDefaultDataPath,
			DiskName:            TestDiskID1,
			InstanceManagerName: TestInstanceManagerName,
		},
	}
	node2 := newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node2.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			StorageScheduled: 0,
			StorageAvailable: 0,
			Conditions: []longhorn.Condition{
				newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusUnknown, ""),
			},
			Type:                longhorn.DiskTypeFilesystem,
			FSType:              TestDiskPathFSType,
			DiskPath:            TestDefaultDataPath,
			DiskName:            TestDiskID1,
			InstanceManagerName: TestInstanceManagerName,
		},
	}

	vol := newVolume(TestVolumeName, 2)
	eng := newEngineForVolume(vol)

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node1,
			TestNode2: node2,
		},
		lhReplicas: []*longhorn.Replica{
			newReplicaForVolume(vol, eng, TestNode1, TestDiskID1),
			newReplicaForVolume(vol, eng, TestNode2, TestDiskID2),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
				},
				DiskStatus: map[string]*longhorn.DiskStatus{
					TestDiskID1: {
						StorageScheduled: TestVolumeSize,
						Conditions: []longhorn.Condition{
							newNodeCondition(longhorn.DiskConditionTypeReady, longhorn.ConditionStatusTrue, ""),
							newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusFalse, string(longhorn.DiskConditionReasonDiskPressure)),
						},
						ScheduledReplica: map[string]int64{
							fixture.lhReplicas[0].Name: fixture.lhReplicas[0].Spec.VolumeSize,
						},
						ScheduledBackingImage: map[string]int64{},
						DiskName:              TestDiskID1,
						DiskUUID:              TestDiskID1,
						Type:                  longhorn.DiskTypeFilesystem,
						FSType:                TestDiskPathFSType,
						DiskPath:              TestDefaultDataPath,
						InstanceManagerName:   TestInstanceManagerName,
					},
				},
			},
			TestNode2: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
				},
				DiskStatus: map[string]*longhorn.DiskStatus{
					TestDiskID1: {
						StorageScheduled: 0,
						StorageAvailable: 0,
						Conditions: []longhorn.Condition{
							newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusUnknown, ""),
						},
						Type:                longhorn.DiskTypeFilesystem,
						FSType:              TestDiskPathFSType,
						DiskPath:            TestDefaultDataPath,
						DiskName:            TestDiskID1,
						InstanceManagerName: TestInstanceManagerName,
					},
				},
			},
		},
		orphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
		s.checkDiskConditions(c, expectation, n)
	}

	s.checkOrphans(c, expectation)
}

func (s *NodeControllerSuite) TestCleanDiskStatus(c *C) {
	var err error

	node1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node1.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			StorageScheduled: 0,
			StorageAvailable: 0,
			Conditions: []longhorn.Condition{
				newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
			},
			DiskName: TestDiskID1,
		},
		"unavailable-disk": {
			StorageScheduled: 0,
			StorageAvailable: 0,
			Conditions: []longhorn.Condition{
				newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
			},
		},
	}
	node2 := newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node2.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			StorageScheduled:    0,
			StorageAvailable:    0,
			Type:                longhorn.DiskTypeFilesystem,
			FSType:              TestDiskPathFSType,
			DiskPath:            TestDefaultDataPath,
			DiskName:            TestDiskID1,
			InstanceManagerName: TestInstanceManagerName,
		},
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node1,
			TestNode2: node2,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
				},
				DiskStatus: map[string]*longhorn.DiskStatus{
					TestDiskID1: {
						StorageScheduled: 0,
						StorageAvailable: 0,
						Conditions: []longhorn.Condition{
							newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusFalse, string(longhorn.DiskConditionReasonDiskPressure)),
							newNodeCondition(longhorn.DiskConditionTypeReady, longhorn.ConditionStatusTrue, ""),
						},
						ScheduledReplica:      map[string]int64{},
						ScheduledBackingImage: map[string]int64{},
						DiskName:              TestDiskID1,
						DiskUUID:              TestDiskID1,
						Type:                  longhorn.DiskTypeFilesystem,
						FSType:                TestDiskPathFSType,
						DiskPath:              TestDefaultDataPath,
						InstanceManagerName:   TestInstanceManagerName,
					},
				},
			},
			TestNode2: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
				},
				DiskStatus: map[string]*longhorn.DiskStatus{
					TestDiskID1: {
						StorageScheduled:    0,
						StorageAvailable:    0,
						Type:                longhorn.DiskTypeFilesystem,
						FSType:              TestDiskPathFSType,
						DiskPath:            TestDefaultDataPath,
						DiskName:            TestDiskID1,
						InstanceManagerName: TestInstanceManagerName,
					},
				},
			},
		},
		orphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
		s.checkDiskConditions(c, expectation, n)
	}

	s.checkOrphans(c, expectation)
}

func (s *NodeControllerSuite) TestDisableDiskOnFilesystemChange(c *C) {
	var err error

	node1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node1.Spec.Disks = map[string]longhorn.DiskSpec{
		TestDiskID1: {
			Type:            longhorn.DiskTypeFilesystem,
			Path:            TestDefaultDataPath,
			DiskDriver:      longhorn.DiskDriverNone,
			AllowScheduling: true,
			StorageReserved: 0,
		},
	}
	node1.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			StorageScheduled: 0,
			StorageAvailable: 0,
			StorageMaximum:   TestDiskSize,
			Conditions: []longhorn.Condition{
				newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
				newNodeCondition(longhorn.DiskConditionTypeReady, longhorn.ConditionStatusTrue, ""),
			},
			DiskName:            TestDiskID1,
			DiskUUID:            "new-uuid",
			Type:                longhorn.DiskTypeFilesystem,
			FSType:              TestDiskPathFSType,
			DiskPath:            TestDefaultDataPath,
			InstanceManagerName: TestInstanceManagerName,
		},
	}

	node2 := newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node2.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			DiskName:            TestDiskID1,
			StorageScheduled:    0,
			StorageAvailable:    0,
			Type:                longhorn.DiskTypeFilesystem,
			FSType:              TestDiskPathFSType,
			DiskPath:            TestDefaultDataPath,
			InstanceManagerName: TestInstanceManagerName,
		},
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node1,
			TestNode2: node2,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
				},
				DiskStatus: map[string]*longhorn.DiskStatus{
					TestDiskID1: {
						StorageScheduled: 0,
						StorageAvailable: 0,
						Conditions: []longhorn.Condition{
							newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusFalse, string(longhorn.DiskConditionReasonDiskNotReady)),
							newNodeCondition(longhorn.DiskConditionTypeReady, longhorn.ConditionStatusFalse, string(longhorn.DiskConditionReasonDiskFilesystemChanged)),
						},
						ScheduledReplica:      map[string]int64{},
						ScheduledBackingImage: map[string]int64{},
						DiskName:              TestDiskID1,
						DiskUUID:              "new-uuid",
						Type:                  longhorn.DiskTypeFilesystem,
						FSType:                TestDiskPathFSType,
						DiskPath:              TestDefaultDataPath,
						InstanceManagerName:   TestInstanceManagerName,
					},
				},
			},
			TestNode2: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
				},
				DiskStatus: map[string]*longhorn.DiskStatus{
					TestDiskID1: {
						DiskName:            TestDiskID1,
						StorageScheduled:    0,
						StorageAvailable:    0,
						Type:                longhorn.DiskTypeFilesystem,
						FSType:              TestDiskPathFSType,
						DiskPath:            TestDefaultDataPath,
						InstanceManagerName: TestInstanceManagerName,
					},
				},
			},
		},
		orphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
		s.checkDiskConditions(c, expectation, n)
	}

	s.checkOrphans(c, expectation)
}

func (s *NodeControllerSuite) TestCreateDefaultInstanceManager(c *C) {
	var err error

	node1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node1.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			StorageScheduled: 0,
			StorageAvailable: 0,
			Conditions: []longhorn.Condition{
				newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
			},
			Type:     longhorn.DiskTypeFilesystem,
			DiskName: TestDiskID1,
		},
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node1,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
				},
				DiskStatus: map[string]*longhorn.DiskStatus{
					TestDiskID1: {
						StorageScheduled: 0,
						StorageAvailable: 0,
						Conditions: []longhorn.Condition{
							newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusFalse, string(longhorn.DiskConditionReasonDiskPressure)),
							newNodeCondition(longhorn.DiskConditionTypeReady, longhorn.ConditionStatusTrue, ""),
						},
						DiskName:              TestDiskID1,
						ScheduledReplica:      map[string]int64{},
						ScheduledBackingImage: map[string]int64{},
						DiskUUID:              TestDiskID1,
						Type:                  longhorn.DiskTypeFilesystem,
						FSType:                TestDiskPathFSType,
						DiskPath:              TestDefaultDataPath,
						InstanceManagerName:   TestInstanceManagerName,
					},
				},
			},
		},
		instanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: newInstanceManager(
				TestInstanceManagerName, longhorn.InstanceManagerStateRunning,
				TestOwnerID1, TestNode1, TestIP1,
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				longhorn.DataEngineTypeV1,
				TestInstanceManagerImage,
				false,
			),
		},
		orphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
		s.checkDiskConditions(c, expectation, n)
	}

	s.checkInstanceManagers(c, expectation)
	s.checkOrphans(c, expectation)
}

func (s *NodeControllerSuite) TestCleanupRedundantInstanceManagers(c *C) {
	var err error

	node1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node1.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			StorageScheduled: 0,
			StorageAvailable: 0,
			Conditions: []longhorn.Condition{
				newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
			},
			Type:     longhorn.DiskTypeFilesystem,
			DiskName: TestDiskID1,
		},
	}

	extraInstanceManager := newInstanceManager(
		"extra-instance-manager-name", longhorn.InstanceManagerStateRunning,
		TestOwnerID1, TestNode1, TestIP1,
		map[string]longhorn.InstanceProcess{
			ExistingInstance: {
				Spec: longhorn.InstanceProcessSpec{
					Name: ExistingInstance,
				},
				Status: longhorn.InstanceProcessStatus{
					State:     longhorn.InstanceStateRunning,
					PortStart: TestPort1,
				},
			},
		},
		map[string]longhorn.InstanceProcess{},
		map[string]longhorn.InstanceProcess{},
		longhorn.DataEngineTypeV1,
		TestExtraInstanceManagerImage,
		false,
	)
	extraInstanceManager.Spec.Image = TestExtraInstanceManagerImage

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node1,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName:       DefaultInstanceManagerTestNode1,
			"extra-instance-manager-name": extraInstanceManager,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
				},
				DiskStatus: map[string]*longhorn.DiskStatus{
					TestDiskID1: {
						StorageScheduled: 0,
						StorageAvailable: 0,
						Conditions: []longhorn.Condition{
							newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusFalse, string(longhorn.DiskConditionReasonDiskPressure)),
							newNodeCondition(longhorn.DiskConditionTypeReady, longhorn.ConditionStatusTrue, ""),
						},
						DiskName:              TestDiskID1,
						ScheduledReplica:      map[string]int64{},
						ScheduledBackingImage: map[string]int64{},
						DiskUUID:              TestDiskID1,
						Type:                  longhorn.DiskTypeFilesystem,
						FSType:                TestDiskPathFSType,
						DiskPath:              TestDefaultDataPath,
						InstanceManagerName:   TestInstanceManagerName,
					},
				},
			},
		},
		instanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: newInstanceManager(
				TestInstanceManagerName, longhorn.InstanceManagerStateRunning,
				TestOwnerID1, TestNode1, TestIP1,
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				longhorn.DataEngineTypeV1,
				TestInstanceManagerImage,
				false,
			),
			"extra-instance-manager-name": extraInstanceManager,
		},
		orphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
		s.checkDiskConditions(c, expectation, n)
	}

	s.checkInstanceManagers(c, expectation)
	s.checkOrphans(c, expectation)
}

func (s *NodeControllerSuite) TestCleanupObsoleteLocalInstanceManagerAfterReplacementIsRunning(c *C) {
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	instance := map[string]longhorn.InstanceProcess{
		ExistingInstance: {
			Spec: longhorn.InstanceProcessSpec{Name: ExistingInstance},
			Status: longhorn.InstanceProcessStatus{
				State: longhorn.InstanceStateRunning,
			},
		},
	}
	current := newInstanceManager(
		"current-local-instance-manager", longhorn.InstanceManagerStateRunning,
		TestOwnerID1, TestNode1, TestIP1, instance, instance, map[string]longhorn.InstanceProcess{},
		longhorn.DataEngineTypeLocal, TestInstanceManagerImage, false,
	)
	obsolete := newInstanceManager(
		"obsolete-local-instance-manager", longhorn.InstanceManagerStateRunning,
		TestOwnerID1, TestNode1, TestIP1, instance, instance, map[string]longhorn.InstanceProcess{},
		longhorn.DataEngineTypeLocal, TestExtraInstanceManagerImage, false,
	)

	s.initTest(c, &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{TestNode1: node},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameLocalDataEngine):             newSetting(string(types.SettingNameLocalDataEngine), "true"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
			current.Name:            current,
			obsolete.Name:           obsolete,
		},
	})

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	_, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), current.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	_, err = s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), obsolete.Name, metav1.GetOptions{})
	c.Assert(apierrors.IsNotFound(err), Equals, true)
}

// newLVMDiskSpec returns an lvm disk for the local data engine tests.
func newLVMDiskSpec() longhorn.DiskSpec {
	return longhorn.DiskSpec{
		Type:            longhorn.DiskTypeLVM,
		Path:            "/dev/sdb",
		DiskDriver:      longhorn.DiskDriverNone,
		AllowScheduling: true,
	}
}

func defaultLocalInstanceManagerName(c *C) string {
	name, err := types.GetInstanceManagerName(longhorn.InstanceManagerTypeAllInOne, TestNode1, TestInstanceManagerImage, string(longhorn.DataEngineTypeLocal))
	c.Assert(err, IsNil)
	return name
}

func newDefaultLocalInstanceManager(c *C, instances map[string]longhorn.InstanceProcess) *longhorn.InstanceManager {
	return newInstanceManager(
		defaultLocalInstanceManagerName(c), longhorn.InstanceManagerStateRunning,
		TestOwnerID1, TestNode1, TestIP1, instances, instances, map[string]longhorn.InstanceProcess{},
		longhorn.DataEngineTypeLocal, TestInstanceManagerImage, false,
	)
}

// initLocalInstanceManagerTest sets up a node controller with the local data
// engine enabled, the given node and the given local instance managers next to
// the default v1 one.
func (s *NodeControllerSuite) initLocalInstanceManagerTest(c *C, node *longhorn.Node, ims ...*longhorn.InstanceManager) {
	lhInstanceManagers := map[string]*longhorn.InstanceManager{
		TestInstanceManagerName: DefaultInstanceManagerTestNode1,
	}
	for _, im := range ims {
		lhInstanceManagers[im.Name] = im
	}
	s.initTest(c, &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{TestNode1: node},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameLocalDataEngine):             newSetting(string(types.SettingNameLocalDataEngine), "true"),
		},
		lhInstanceManagers: lhInstanceManagers,
	})
}

// assertV1InstanceManagerKept checks that the sync left the node's v1 instance
// manager in place, so the local gate never reaches another data engine.
func (s *NodeControllerSuite) assertV1InstanceManagerKept(c *C) {
	im, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), TestInstanceManagerName, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(types.IsDataEngineV1(im.Spec.DataEngine), Equals, true)
}

func (s *NodeControllerSuite) listLocalInstanceManagers(c *C) []longhorn.InstanceManager {
	imList, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	local := []longhorn.InstanceManager{}
	for _, im := range imList.Items {
		if types.IsDataEngineLocal(im.Spec.DataEngine) {
			local = append(local, im)
		}
	}
	return local
}

func (s *NodeControllerSuite) TestSkipLocalInstanceManagerCreationWithoutLVMDisk(c *C) {
	// The default node has only a filesystem disk.
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	s.initLocalInstanceManagerTest(c, node)

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	c.Assert(s.listLocalInstanceManagers(c), HasLen, 0)
	s.assertV1InstanceManagerKept(c)
}

func (s *NodeControllerSuite) TestCreateLocalInstanceManagerWithLVMDisk(c *C) {
	skipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() { datastore.SkipListerCheck = skipListerCheck }()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node.Spec.Disks[TestDiskID2] = newLVMDiskSpec()
	s.initLocalInstanceManagerTest(c, node)

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	local := s.listLocalInstanceManagers(c)
	c.Assert(local, HasLen, 1)
	c.Assert(local[0].Name, Equals, defaultLocalInstanceManagerName(c))
	c.Assert(local[0].Spec.NodeID, Equals, TestNode1)
	s.assertV1InstanceManagerKept(c)
}

func (s *NodeControllerSuite) TestCleanupLocalInstanceManagerAfterLastLVMDiskRemoved(c *C) {
	// The LVM disk is gone from both spec and status and the instance manager is idle.
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	im := newDefaultLocalInstanceManager(c, map[string]longhorn.InstanceProcess{})
	s.initLocalInstanceManagerTest(c, node, im)

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	_, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
	c.Assert(apierrors.IsNotFound(err), Equals, true)
	s.assertV1InstanceManagerKept(c)
}

func (s *NodeControllerSuite) TestKeepLocalInstanceManagerWithRunningInstanceWithoutLVMDisk(c *C) {
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	instances := map[string]longhorn.InstanceProcess{
		ExistingInstance: {
			Spec:   longhorn.InstanceProcessSpec{Name: ExistingInstance},
			Status: longhorn.InstanceProcessStatus{State: longhorn.InstanceStateRunning},
		},
	}
	im := newDefaultLocalInstanceManager(c, instances)
	s.initLocalInstanceManagerTest(c, node, im)

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	_, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	s.assertV1InstanceManagerKept(c)
}

func (s *NodeControllerSuite) TestCleanupAllInstanceManagers(c *C) {
	var err error

	node1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	node1.Spec.Disks = map[string]longhorn.DiskSpec{}
	node1.Status.DiskStatus = map[string]*longhorn.DiskStatus{}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node1,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	expectation := &NodeControllerExpectation{
		nodeStatus: map[string]*longhorn.NodeStatus{
			TestNode1: {
				Conditions: []longhorn.Condition{
					newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
					newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
				},
				DiskStatus: map[string]*longhorn.DiskStatus{},
			},
		},
		instanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: newInstanceManager(
				TestInstanceManagerName, longhorn.InstanceManagerStateRunning,
				TestOwnerID1, TestNode1, TestIP1,
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				longhorn.DataEngineTypeV1,
				TestInstanceManagerImage,
				false,
			),
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)

		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)

		s.checkNodeConditions(c, expectation, n)
	}

	s.checkInstanceManagers(c, expectation)
}

func (s *NodeControllerSuite) TestEventOnNotReady(c *C) {
	var err error

	node1 := newKubernetesNode(
		TestNode1,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionTrue,
	)

	node2 := newKubernetesNode(
		TestNode2,
		corev1.ConditionTrue,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionTrue,
	)

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: node1,
			TestNode2: node2,
		},
	}

	expectation := &NodeControllerExpectation{
		events: map[string]*corev1.Event{
			"node2-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Node test-node-name-2 is ready",
			},
			"node-schedulable": {
				Type:    "Normal",
				Reason:  "Schedulable",
				Message: "",
			},
			"disk-wait-ready": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be ready",
			},
			"disk-wait-schedulable": {
				Type:    "Warning",
				Reason:  "Schedulable",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be schedulable",
			},
			"disk-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Disk fsid(/var/lib/longhorn) on node test-node-name-1 is ready",
			},
			"node1-not-ready": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Kubernetes node test-node-name-1 not ready",
			},
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)
	}

	s.checkEvents(c, expectation)
}

func (s *NodeControllerSuite) TestEventOnDiskPressure(c *C) {
	var err error

	node1 := newKubernetesNode(
		TestNode1,
		corev1.ConditionTrue,
		corev1.ConditionTrue,  // disk
		corev1.ConditionFalse, // memory
		corev1.ConditionFalse, // pid
		corev1.ConditionFalse, // network
		corev1.ConditionTrue,
	)

	node2 := newKubernetesNode(
		TestNode2,
		corev1.ConditionTrue,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionTrue,
	)

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: node1,
			TestNode2: node2,
		},
	}

	expectation := &NodeControllerExpectation{
		events: map[string]*corev1.Event{
			"node2-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Node test-node-name-2 is ready",
			},
			"node-schedulable": {
				Type:    "Normal",
				Reason:  "Schedulable",
				Message: "",
			},
			"disk-wait-ready": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be ready",
			},
			"disk-wait-schedulable": {
				Type:    "Warning",
				Reason:  "Schedulable",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be schedulable",
			},
			"disk-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Disk fsid(/var/lib/longhorn) on node test-node-name-1 is ready",
			},
			"node1-disk-pressure": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Kubernetes node test-node-name-1 has pressure",
			},
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)
	}

	s.checkEvents(c, expectation)
}

func (s *NodeControllerSuite) TestEventOnMemoryPressure(c *C) {
	var err error

	node1 := newKubernetesNode(
		TestNode1,
		corev1.ConditionTrue,
		corev1.ConditionFalse, // disk
		corev1.ConditionTrue,  // memory
		corev1.ConditionFalse, // pid
		corev1.ConditionFalse, // network
		corev1.ConditionTrue,
	)

	node2 := newKubernetesNode(
		TestNode2,
		corev1.ConditionTrue,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionTrue,
	)

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: node1,
			TestNode2: node2,
		},
	}

	expectation := &NodeControllerExpectation{
		events: map[string]*corev1.Event{
			"node2-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Node test-node-name-2 is ready",
			},
			"node-schedulable": {
				Type:    "Normal",
				Reason:  "Schedulable",
				Message: "",
			},
			"disk-wait-ready": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be ready",
			},
			"disk-wait-schedulable": {
				Type:    "Warning",
				Reason:  "Schedulable",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be schedulable",
			},
			"disk-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Disk fsid(/var/lib/longhorn) on node test-node-name-1 is ready",
			},
			"node1-memory-pressure": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Kubernetes node test-node-name-1 has pressure",
			},
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)
	}

	s.checkEvents(c, expectation)
}

func (s *NodeControllerSuite) TestEventOnPidPressure(c *C) {
	var err error

	node1 := newKubernetesNode(
		TestNode1,
		corev1.ConditionTrue,
		corev1.ConditionFalse, // disk
		corev1.ConditionFalse, // memory
		corev1.ConditionTrue,  // pid
		corev1.ConditionFalse, // network
		corev1.ConditionTrue,
	)

	node2 := newKubernetesNode(
		TestNode2,
		corev1.ConditionTrue,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionTrue,
	)

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: node1,
			TestNode2: node2,
		},
	}

	expectation := &NodeControllerExpectation{
		events: map[string]*corev1.Event{
			"node2-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Node test-node-name-2 is ready",
			},
			"node-schedulable": {
				Type:    "Normal",
				Reason:  "Schedulable",
				Message: "",
			},
			"disk-wait-ready": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be ready",
			},
			"disk-wait-schedulable": {
				Type:    "Warning",
				Reason:  "Schedulable",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be schedulable",
			},
			"disk-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Disk fsid(/var/lib/longhorn) on node test-node-name-1 is ready",
			},
			"node1-pid-pressure": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Kubernetes node test-node-name-1 has pressure",
			},
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)
	}

	s.checkEvents(c, expectation)
}

func (s *NodeControllerSuite) TestEventOnNetworkPressure(c *C) {
	var err error

	node1 := newKubernetesNode(
		TestNode1,
		corev1.ConditionTrue,
		corev1.ConditionFalse, // disk
		corev1.ConditionFalse, // memory
		corev1.ConditionFalse, // pid
		corev1.ConditionTrue,  // network
		corev1.ConditionTrue,
	)

	node2 := newKubernetesNode(
		TestNode2,
		corev1.ConditionTrue,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionTrue,
	)

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: node1,
			TestNode2: node2,
		},
	}

	expectation := &NodeControllerExpectation{
		events: map[string]*corev1.Event{
			"node2-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Node test-node-name-2 is ready",
			},
			"node-schedulable": {
				Type:    "Normal",
				Reason:  "Schedulable",
				Message: "",
			},
			"disk-wait-ready": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be ready",
			},
			"disk-wait-schedulable": {
				Type:    "Warning",
				Reason:  "Schedulable",
				Message: "Waiting for disk fsid (/var/lib/longhorn) on node test-node-name-1 to be schedulable",
			},
			"disk-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Disk fsid(/var/lib/longhorn) on node test-node-name-1 is ready",
			},
			"node1-network-pressure": {
				Type:    "Warning",
				Reason:  "Ready",
				Message: "Kubernetes node test-node-name-1 has pressure",
			},
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)
	}

	s.checkEvents(c, expectation)
}

func (s *NodeControllerSuite) TestNoEventOnUnknownTrueNodeCondition(c *C) {
	var err error

	node1 := newKubernetesNode(
		TestNode1,
		corev1.ConditionTrue,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionTrue,
	)
	node1.Status.Conditions = append(node1.Status.Conditions, corev1.NodeCondition{
		Type:    "EtcdIsVoter",
		Status:  corev1.ConditionTrue,
		Reason:  "MemberNotLearner",
		Message: "Node is a voting member of the etcd cluster",
	})

	node2 := newKubernetesNode(
		TestNode2,
		corev1.ConditionTrue,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionFalse,
		corev1.ConditionTrue,
	)

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: node1,
			TestNode2: node2,
		},
	}

	expectation := &NodeControllerExpectation{
		events: map[string]*corev1.Event{
			"node1-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Node test-node-name-1 is ready",
			},
			"node2-ready": {
				Type:    "Normal",
				Reason:  "Ready",
				Message: "Node test-node-name-2 is ready",
			},
			"node-schedulable": {
				Type:    "Normal",
				Reason:  "Schedulable",
				Message: "",
			},
			"": {
				Type:    "Warning",
				Reason:  "Schedulable",
				Message: "Disk fsid (/var/lib/longhorn) on the node test-node-name-1 is not schedulable for more replica",
			},
		},
	}

	s.initTest(c, fixture)

	for _, node := range fixture.lhNodes {
		if s.controller.controllerID == node.Name {
			err = s.controller.diskMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.environmentCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
			err = s.controller.cpuPolicyCheckMonitor.RunOnce()
			c.Assert(err, IsNil)
		}

		err = s.controller.syncNode(getKey(node, c))
		c.Assert(err, IsNil)
	}

	s.checkEvents(c, expectation)
}

func (s *NodeControllerSuite) TestSyncInstanceManagers(c *C) {
	// Skip the Lister check that occurs on creation of an Instance Manager.
	datastore.SkipListerCheck = true

	var err error

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
	}

	s.initTest(c, fixture)

	defaultInstanceManager := DefaultInstanceManagerTestNode1.DeepCopy()
	defaultInstanceManagerName, err := types.GetInstanceManagerName(
		defaultInstanceManager.Spec.Type,
		defaultInstanceManager.Spec.NodeID,
		defaultInstanceManager.Spec.Image,
		string(defaultInstanceManager.Spec.DataEngine))
	c.Assert(err, IsNil)

	defaultInstanceManager.Name = defaultInstanceManagerName

	type instanceManagerCases struct {
		existingInstanceManagers map[string]*longhorn.InstanceManager
		isLabeled                bool
		isExpectError            bool
	}
	testCases := map[string]instanceManagerCases{
		"instance manager should be deleted and requeue node when instance manager labels are missing": {
			existingInstanceManagers: map[string]*longhorn.InstanceManager{
				defaultInstanceManagerName: defaultInstanceManager,
			},
			isLabeled:     false,
			isExpectError: false,
		},
	}

	for testName, testCase := range testCases {
		fmt.Printf("testing %v", testName)

		node := fixture.lhNodes[TestNode1]

		if !testCase.isLabeled {
			existingInstanceManagers := testCase.existingInstanceManagers
			for name := range existingInstanceManagers {
				existingInstanceManagers[name].Labels = nil
			}
			fixture.lhInstanceManagers = existingInstanceManagers
		}

		for _, instanceManager := range testCase.existingInstanceManagers {
			im, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), instanceManager.Name, metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				c.Assert(err, IsNil)
			}
			if im != nil && err == nil {
				err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Delete(context.TODO(), instanceManager.Name, metav1.DeleteOptions{})
				c.Assert(err, IsNil)
			}

			im, err = s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), instanceManager, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			c.Assert(im, NotNil)

			err = s.lhInstanceManagerIndexer.Add(im)
			c.Assert(err, IsNil)
		}

		err = s.controller.syncInstanceManagers(node)
		if len(testCase.existingInstanceManagers) > 0 {
			instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
			c.Assert(err, IsNil)
			c.Assert(len(instanceManagers.Items), Equals, 0)
		} else {
			c.Assert(err, IsNil)
		}

		// Simulate the enqueue.
		err = s.controller.syncInstanceManagers(node)
		if testCase.isExpectError {
			c.Assert(err, NotNil)
			continue
		}
		c.Assert(err, IsNil)

		instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
		c.Assert(err, IsNil)
		c.Assert(len(instanceManagers.Items), Equals, len(testCase.existingInstanceManagers))
	}
}

func (s *NodeControllerSuite) TestNodeControllerIsResponsibleForSystemManagedComponentsNodeSelectorSetting(c *C) {
	setting := newSetting(string(types.SettingNameSystemManagedComponentsNodeSelector), "lh-12834-node-selector:selected")
	c.Assert(s.controller.isResponsibleForSetting(setting), Equals, true)
}

func (s *NodeControllerSuite) TestNodeControllerIsResponsibleForNodeDiskHealthMonitoringSetting(c *C) {
	setting := newSetting(string(types.SettingNameNodeDiskHealthMonitoring), "false")
	c.Assert(s.controller.isResponsibleForSetting(setting), Equals, true)
}

func (s *NodeControllerSuite) TestClearDiskHealthDataWhenNodeDiskHealthMonitoringDisabled(c *C) {
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	node.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			Type:                longhorn.DiskTypeFilesystem,
			FSType:              TestDiskPathFSType,
			DiskPath:            TestDefaultDataPath,
			DiskName:            TestDiskID1,
			DiskUUID:            TestDiskID1,
			InstanceManagerName: TestInstanceManagerName,
			HealthData: map[string]longhorn.HealthData{
				"smart": {Source: longhorn.HealthDataSourceSMART, HealthStatus: longhorn.HealthDataStatusFailed},
			},
			HealthDataLastCollectedAt: metav1.Now(),
			Conditions: types.SetCondition(nil, longhorn.DiskConditionTypeHealthDataCollected, longhorn.ConditionStatusFalse,
				longhorn.DiskConditionReasonHealthDataCollectionFailed, "failed to collect health data"),
		},
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{TestNode1: node},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameNodeDiskHealthMonitoring):    newSetting(string(types.SettingNameNodeDiskHealthMonitoring), "false"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue),
		},
	}
	s.initTest(c, fixture)

	c.Assert(s.controller.diskMonitor.RunOnce(), IsNil)
	c.Assert(s.controller.environmentCheckMonitor.RunOnce(), IsNil)
	c.Assert(s.controller.cpuPolicyCheckMonitor.RunOnce(), IsNil)
	c.Assert(s.controller.syncNode(getKey(node, c)), IsNil)

	n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	diskStatus := n.Status.DiskStatus[TestDiskID1]
	c.Assert(diskStatus, NotNil)
	c.Assert(diskStatus.HealthData, IsNil)
	c.Assert(diskStatus.HealthDataLastCollectedAt.IsZero(), Equals, true)
	c.Assert(types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeHealthDataCollected).Status, Equals, longhorn.ConditionStatusUnknown)
}

func (s *NodeControllerSuite) TestUpdateDiskHealthDataCollectedCondition(c *C) {
	newTestNode := func() *longhorn.Node {
		node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		node.Status.DiskStatus = map[string]*longhorn.DiskStatus{
			TestDiskID1: {
				Type:     longhorn.DiskTypeFilesystem,
				DiskPath: TestDefaultDataPath,
				DiskName: TestDiskID1,
				DiskUUID: TestDiskID1,
			},
		}
		return node
	}
	newTestDiskInfo := func(condition *longhorn.Condition) map[string]*monitor.CollectedDiskInfo {
		info := monitor.NewDiskInfo(TestDiskID1, TestDiskID1, TestDefaultDataPath, longhorn.DiskDriverNone, false,
			&lhtypes.DiskStat{StorageMaximum: TestDiskSize, StorageAvailable: TestDiskAvailableSize}, nil, TestInstanceManagerName, "", "")
		info.HealthDataCondition = condition
		return map[string]*monitor.CollectedDiskInfo{TestDiskID1: info}
	}
	failedCondition := &longhorn.Condition{
		Type:    longhorn.DiskConditionTypeHealthDataCollected,
		Status:  longhorn.ConditionStatusFalse,
		Reason:  longhorn.DiskConditionReasonHealthDataCollectionFailed,
		Message: "failed to collect health data",
	}

	s.initTest(c, &NodeControllerFixture{})

	// The collection failure is recorded in the disk condition.
	node := newTestNode()
	s.controller.updateReadyDiskStatusReadyCondition(node, newTestDiskInfo(failedCondition), true)
	condition := types.GetCondition(node.Status.DiskStatus[TestDiskID1].Conditions, longhorn.DiskConditionTypeHealthDataCollected)
	c.Assert(condition.Status, Equals, longhorn.ConditionStatusFalse)
	c.Assert(condition.Reason, Equals, longhorn.DiskConditionReasonHealthDataCollectionFailed)
	c.Assert(condition.Message, Equals, failedCondition.Message)

	// No collection attempted in this round keeps the recorded condition.
	s.controller.updateReadyDiskStatusReadyCondition(node, newTestDiskInfo(nil), true)
	condition = types.GetCondition(node.Status.DiskStatus[TestDiskID1].Conditions, longhorn.DiskConditionTypeHealthDataCollected)
	c.Assert(condition.Status, Equals, longhorn.ConditionStatusFalse)

	// A successful collection flips the condition.
	s.controller.updateReadyDiskStatusReadyCondition(node, newTestDiskInfo(&longhorn.Condition{
		Type:   longhorn.DiskConditionTypeHealthDataCollected,
		Status: longhorn.ConditionStatusTrue,
	}), true)
	condition = types.GetCondition(node.Status.DiskStatus[TestDiskID1].Conditions, longhorn.DiskConditionTypeHealthDataCollected)
	c.Assert(condition.Status, Equals, longhorn.ConditionStatusTrue)
	c.Assert(condition.Reason, Equals, "")

	// The condition is not set when disk health monitoring is disabled.
	node = newTestNode()
	s.controller.updateReadyDiskStatusReadyCondition(node, newTestDiskInfo(failedCondition), false)
	condition = types.GetCondition(node.Status.DiskStatus[TestDiskID1].Conditions, longhorn.DiskConditionTypeHealthDataCollected)
	c.Assert(condition.Status, Equals, longhorn.ConditionStatusUnknown)
}

func (s *NodeControllerSuite) syncInstanceManagersNodeSelectorCase(c *C, selectorValue string, kubeNodeLabels map[string]string, existingIMs map[string]*longhorn.InstanceManager) map[string]bool {
	datastore.SkipListerCheck = true
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode.Labels = kubeNodeLabels
	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{TestNode1: node},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage):         newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameSystemManagedComponentsNodeSelector): newSetting(string(types.SettingNameSystemManagedComponentsNodeSelector), selectorValue),
		},
		lhInstanceManagers: existingIMs,
		nodes:              map[string]*corev1.Node{TestNode1: kubeNode},
	}
	s.initTest(c, fixture)
	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	ims, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.Background(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	names := map[string]bool{}
	for _, im := range ims.Items {
		names[im.Name] = true
	}
	return names
}

func (s *NodeControllerSuite) TestSyncInstanceManagersCreatesDefaultWhenSystemManagedSelectorMatches(c *C) {
	defaultInstanceManagerName, err := types.GetInstanceManagerName(longhorn.InstanceManagerTypeAllInOne, TestNode1, TestInstanceManagerImage, string(longhorn.DataEngineTypeV1))
	c.Assert(err, IsNil)

	names := s.syncInstanceManagersNodeSelectorCase(c, "lh-12834-node-selector:selected", map[string]string{"lh-12834-node-selector": "selected"}, map[string]*longhorn.InstanceManager{})

	c.Assert(names, DeepEquals, map[string]bool{defaultInstanceManagerName: true})
}

func (s *NodeControllerSuite) TestSyncInstanceManagersSkipsCreateWhenSystemManagedSelectorDoesNotMatch(c *C) {
	names := s.syncInstanceManagersNodeSelectorCase(c, "lh-12834-node-selector:selected", map[string]string{"lh-12834-node-selector": "excluded"}, map[string]*longhorn.InstanceManager{})

	c.Assert(names, HasLen, 0)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersDeletesIdleWhenSystemManagedSelectorDoesNotMatch(c *C) {
	defaultInstanceManagerName, err := types.GetInstanceManagerName(longhorn.InstanceManagerTypeAllInOne, TestNode1, TestInstanceManagerImage, string(longhorn.DataEngineTypeV1))
	c.Assert(err, IsNil)
	existingIM := DefaultInstanceManagerTestNode1.DeepCopy()
	existingIM.Name = defaultInstanceManagerName
	existingIM.Status.CurrentState = longhorn.InstanceManagerStateRunning
	existingIM.Status.InstanceEngines = map[string]longhorn.InstanceProcess{}
	existingIM.Status.InstanceEngineFrontends = map[string]longhorn.InstanceProcess{}
	existingIM.Status.InstanceReplicas = map[string]longhorn.InstanceProcess{}

	names := s.syncInstanceManagersNodeSelectorCase(c, "lh-12834-node-selector:selected", map[string]string{"lh-12834-node-selector": "excluded"}, map[string]*longhorn.InstanceManager{defaultInstanceManagerName: existingIM})

	c.Assert(names, HasLen, 0)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersKeepsRunningInstanceWhenSystemManagedSelectorDoesNotMatch(c *C) {
	defaultInstanceManagerName, err := types.GetInstanceManagerName(longhorn.InstanceManagerTypeAllInOne, TestNode1, TestInstanceManagerImage, string(longhorn.DataEngineTypeV1))
	c.Assert(err, IsNil)
	existingIM := DefaultInstanceManagerTestNode1.DeepCopy()
	existingIM.Name = defaultInstanceManagerName
	existingIM.Status.CurrentState = longhorn.InstanceManagerStateRunning
	existingIM.Status.InstanceReplicas = map[string]longhorn.InstanceProcess{
		ExistingInstance: {
			Spec: longhorn.InstanceProcessSpec{Name: ExistingInstance},
			Status: longhorn.InstanceProcessStatus{
				State: longhorn.InstanceStateRunning,
			},
		},
	}

	names := s.syncInstanceManagersNodeSelectorCase(c, "lh-12834-node-selector:selected", map[string]string{"lh-12834-node-selector": "excluded"}, map[string]*longhorn.InstanceManager{defaultInstanceManagerName: existingIM})

	c.Assert(names, DeepEquals, map[string]bool{defaultInstanceManagerName: true})
}

func (s *NodeControllerSuite) TestKubeNodeNFSCapabilityCondition(c *C) {
	var err error

	// Create a mock kernel config file
	err = os.MkdirAll(TestKernelConfigDIR, 0755)
	c.Assert(err, IsNil)
	defer func() {
		if closeErr := os.RemoveAll(TestKernelConfigFilePath); closeErr != nil {
			c.Logf("Warning: failed to remove %s: %v", TestKernelConfigFilePath, closeErr)
		}
	}()

	// The content of the mock kernel config
	mockKernelConfigContent := `CONFIG_DM_CRYPT=y
CONFIG_NFS_V4=m
CONFIG_NFS_V4_1=m
CONFIG_NFS_V4_2=y`

	genKernelConfig := func(content string) {
		err = os.WriteFile(TestKernelConfigFilePath, []byte(content), 0644)
		c.Assert(err, IsNil)
	}

	// Create a mock NFS mount config file
	err = os.MkdirAll(TestSystemEtcDIR, 0755)
	c.Assert(err, IsNil)
	defer func() {
		if closeErr := os.RemoveAll(TestSystemEtcDIR); closeErr != nil {
			c.Logf("Warning: failed to remove %s: %v", TestSystemEtcDIR, closeErr)
		}
	}()

	// The content of the mock NFS mount config
	genNFSMountConf := func(nfsVer string) {
		data := fmt.Sprintf("[ NFSMount_Global_Options ]\nDefaultvers=%s\n", nfsVer)
		err := os.WriteFile(TestNFSMountConfigPath, []byte(data), 0644)
		c.Assert(err, IsNil)
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
			TestNode2: newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, ""),
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			TestInstanceManagerName: DefaultInstanceManagerTestNode1,
		},
		lhOrphans: map[string]*longhorn.Orphan{
			DefaultOrphanTestNode1.Name: DefaultOrphanTestNode1,
		},
		pods: map[string]*corev1.Pod{
			TestDaemon1: newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, &MountPropagationBidirectional),
			TestDaemon2: newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, &MountPropagationBidirectional),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: newKubernetesNode(
				TestNode1,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
			TestNode2: newKubernetesNode(
				TestNode2,
				corev1.ConditionTrue,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionFalse,
				corev1.ConditionTrue,
			),
		},
	}

	s.initTest(c, fixture)

	type nfsConfigCases struct {
		setup                 func()
		expectConditionStatus longhorn.ConditionStatus
		expectConditionReason string
	}
	testCases := map[string]nfsConfigCases{
		"it is acceptable when nfsmount.conf is not present": {
			func() {
				genKernelConfig(mockKernelConfigContent)
				_, err := os.Stat(TestNFSMountConfigPath)
				c.Assert(os.IsNotExist(err), Equals, true)
			},
			longhorn.ConditionStatusTrue,
			"",
		},
		"it is acceptable when default NFS version set to 4": {
			func() {
				genKernelConfig(mockKernelConfigContent)
				genNFSMountConf("4")
			},
			longhorn.ConditionStatusTrue,
			"",
		},
		"it is acceptable when default NFS version set to 4.0": {
			func() {
				genKernelConfig(mockKernelConfigContent)
				genNFSMountConf("4.0")
			},
			longhorn.ConditionStatusTrue,
			"",
		},
		"it is acceptable when default NFS version set to 4.1": {
			func() {
				genKernelConfig(mockKernelConfigContent)
				genNFSMountConf("4.1")
			},
			longhorn.ConditionStatusTrue,
			"",
		},
		"it is acceptable when default NFS version set to 4.2": {
			func() {
				genKernelConfig(mockKernelConfigContent)
				genNFSMountConf("4.2")
			},
			longhorn.ConditionStatusTrue,
			"",
		},
		"it is not acceptable when no kernel module enabled for NFS": {
			func() {
				genKernelConfig("CONFIG_DM_CRYPT=y")
				genNFSMountConf("4.3")
			},
			longhorn.ConditionStatusFalse,
			longhorn.NodeConditionReasonNFSClientIsNotFound,
		},
		"it is not acceptable when default NFS version newer than 4.2": {
			func() {
				genKernelConfig(mockKernelConfigContent)
				genNFSMountConf("4.3")
			},
			longhorn.ConditionStatusFalse,
			longhorn.NodeConditionReasonNFSClientIsMisconfigured,
		},
		"it is not acceptable when default NFS version older then 4": {
			func() {
				genKernelConfig(mockKernelConfigContent)
				genNFSMountConf("3")
			},
			longhorn.ConditionStatusFalse,
			longhorn.NodeConditionReasonNFSClientIsMisconfigured,
		},
		"it is not acceptable when default NFS version illegal value": {
			func() {
				genKernelConfig(mockKernelConfigContent)
				genNFSMountConf("???")
			},
			longhorn.ConditionStatusFalse,
			longhorn.NodeConditionReasonNFSClientIsMisconfigured,
		},
		"it is not acceptable when default NFS version empty value": {
			func() {
				genKernelConfig(mockKernelConfigContent)
				genNFSMountConf("")
			},
			longhorn.ConditionStatusFalse,
			longhorn.NodeConditionReasonNFSClientIsMisconfigured,
		},
	}

	for testName, testCase := range testCases {
		fmt.Printf("testing %v", testName)
		func(setup func(), expectConditionStatus longhorn.ConditionStatus, expectConditionReason string) {
			setup()
			defer func() {
				if closeErr := os.Remove(TestNFSMountConfigPath); closeErr != nil {
					c.Logf("Warning: failed to remove %s: %v", TestNFSMountConfigPath, closeErr)
				}
			}()

			expectation := &NodeControllerExpectation{
				nodeStatus: map[string]*longhorn.NodeStatus{
					TestNode1: {
						Conditions: []longhorn.Condition{
							newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
							newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
							newNodeCondition(longhorn.NodeConditionTypeMountPropagation, longhorn.ConditionStatusTrue, ""),
						},
					},
					TestNode2: {
						Conditions: []longhorn.Condition{
							newNodeCondition(longhorn.NodeConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
							newNodeCondition(longhorn.NodeConditionTypeReady, longhorn.ConditionStatusTrue, ""),
						},
					},
				},
			}

			for _, node := range fixture.lhNodes {
				if s.controller.controllerID == node.Name {
					err = s.controller.diskMonitor.RunOnce()
					c.Assert(err, IsNil)
					err = s.controller.environmentCheckMonitor.RunOnce()
					c.Assert(err, IsNil)
					err = s.controller.cpuPolicyCheckMonitor.RunOnce()
					c.Assert(err, IsNil)
				}

				err = s.controller.syncNode(getKey(node, c))
				c.Assert(err, IsNil)

				n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Get(context.TODO(), node.Name, metav1.GetOptions{})
				c.Assert(err, IsNil)

				s.checkNodeConditions(c, expectation, n)
			}
		}(testCase.setup, testCase.expectConditionStatus, testCase.expectConditionReason)
	}
}

func (s *NodeControllerSuite) TestShouldConsiderOnDemandRequest(c *C) {
	testCases := []struct {
		name            string
		requestedAt     string
		lastCompletedAt string
		expected        bool
		expectErr       bool
		errPattern      string
	}{
		{
			name:            "no request",
			requestedAt:     "",
			lastCompletedAt: "2026-03-09T09:00:00Z",
			expected:        false,
		},
		{
			name:            "first request",
			requestedAt:     "2026-03-09T10:00:00Z",
			lastCompletedAt: "",
			expected:        true,
		},
		{
			name:            "new request",
			requestedAt:     "2026-03-09T10:00:00Z",
			lastCompletedAt: "2026-03-09T09:00:00Z",
			expected:        true,
		},
		{
			name:            "old request",
			requestedAt:     "2026-03-09T08:00:00Z",
			lastCompletedAt: "2026-03-09T09:00:00Z",
			expected:        false,
		},
		{
			name:            "equal request time",
			requestedAt:     "2026-03-09T09:00:00Z",
			lastCompletedAt: "2026-03-09T09:00:00Z",
			expected:        false,
		},
		{
			name:            "invalid requestedAt",
			requestedAt:     "invalid-time",
			lastCompletedAt: "2026-03-09T09:00:00Z",
			expectErr:       true,
			errPattern:      "failed to parse SnapshotHashingRequestedAt.*",
		},
		{
			name:            "invalid lastCompletedAt",
			requestedAt:     "2026-03-09T10:00:00Z",
			lastCompletedAt: "invalid-time",
			expectErr:       true,
			errPattern:      "failed to parse LastOnDemandSnapshotHashingCompleteAt.*",
		},
	}

	for _, tc := range testCases {
		c.Logf("testing case %q", tc.name)

		v := &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{
				Name: "vol1",
			},
			Spec: longhorn.VolumeSpec{
				SnapshotHashingRequestedAt: tc.requestedAt,
			},
			Status: longhorn.VolumeStatus{
				LastOnDemandSnapshotHashingCompleteAt: tc.lastCompletedAt,
			},
		}

		ok, err := shouldConsiderOnDemandRequest(v)
		if tc.expectErr {
			c.Assert(err, NotNil)
			c.Assert(ok, Equals, false)
			c.Assert(err.Error(), Matches, tc.errPattern)
			continue
		}

		c.Assert(err, IsNil)
		c.Assert(ok, Equals, tc.expected)
	}
}

// -- Helpers --

func (s *NodeControllerSuite) checkNodeConditions(c *C, expectation *NodeControllerExpectation, node *longhorn.Node) {
	// Check that all node status conditions match the expected node status
	// conditions - save for the last transition timestamp and the actual
	// message
	for idx, condition := range node.Status.Conditions {
		condition.LastTransitionTime = ""
		condition.Message = ""
		node.Status.Conditions[idx] = condition
	}
	c.Assert(node.Status.Conditions, DeepEquals, expectation.nodeStatus[node.Name].Conditions)
}

func (s *NodeControllerSuite) checkDiskConditions(c *C, expectation *NodeControllerExpectation, node *longhorn.Node) {
	// Check that all disk status conditions match the expected disk status
	// conditions - save for the last transition timestamp and the actual message
	for fsid, diskStatus := range node.Status.DiskStatus {
		for idx, condition := range diskStatus.Conditions {
			if condition.Status != longhorn.ConditionStatusUnknown {
				c.Assert(condition.LastTransitionTime, Not(Equals), "")
			}
			condition.LastTransitionTime = ""
			condition.Message = ""
			diskStatus.Conditions[idx] = condition
		}
		node.Status.DiskStatus[fsid] = diskStatus
	}
	c.Assert(node.Status.DiskStatus, DeepEquals, expectation.nodeStatus[node.Name].DiskStatus)
}

func (s *NodeControllerSuite) checkInstanceManagers(c *C, expectation *NodeControllerExpectation) {
	// Check that all existing instance managers are expected and all expected
	// instance managers are existing
	imList, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)

	for _, im := range imList.Items {
		_, exists := expectation.instanceManagers[im.Name]
		c.Assert(exists, Equals, true)
	}

	for _, im := range expectation.instanceManagers {
		_, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
	}
}

func (s *NodeControllerSuite) checkOrphans(c *C, expectation *NodeControllerExpectation) {
	// Check that all existing orphans are expected and all expected orphans are
	// existing
	orphanList, err := s.lhClient.LonghornV1beta2().Orphans(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)

	for _, orphan := range orphanList.Items {
		_, exists := expectation.orphans[orphan.Name]
		c.Assert(exists, Equals, true)
	}

	for _, expect := range expectation.orphans {
		_, err := s.lhClient.LonghornV1beta2().Orphans(TestNamespace).Get(context.TODO(), expect.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
	}
}

func (s *NodeControllerSuite) checkEvents(c *C, expectation *NodeControllerExpectation) {
	recordedEvents := []string{}

	// extract recorded events from buffered channel into array for easier
	// handling
out:
	for i := 0; i < eventRecorderBufferSize; i++ {
		select {
		case event, ok := <-(s.eventRecorder).Events:
			if ok {
				recordedEvents = append(recordedEvents, event)
				c.Logf("recorded event: %v", event)
			} else {
				break out
			}
		default:
			break out
		}
	}

	// check that there have not been any unexpected events
	for _, event := range recordedEvents {
		match := false
		for _, expect := range expectation.events {
			if strings.Contains(event, expect.Type) && strings.Contains(event, expect.Reason) && strings.Contains(event, expect.Message) {
				match = true
				break
			}
		}
		c.Assert(match, Equals, true, Commentf("unexpected event \"%v\"", event))
	}

	// check that all expected events have been emitted
	for _, expect := range expectation.events {
		match := false
		for _, event := range recordedEvents {
			if strings.Contains(event, expect.Type) && strings.Contains(event, expect.Reason) && strings.Contains(event, expect.Message) {
				match = true
				break
			}
		}
		c.Assert(match, Equals, true, Commentf("failed to find expected event \"%v %v %v\"", expect.Type, expect.Reason, expect.Message))
	}
}

func (s *NodeControllerSuite) initTest(c *C, fixture *NodeControllerFixture) {
	c.Assert(s.kubeClient, NotNil)
	c.Assert(s.lhClient, NotNil)
	c.Assert(s.extensionsClient, NotNil)

	for _, node := range fixture.lhNodes {
		n, err := s.lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(n, NotNil)
		err = s.lhNodeIndexer.Add(n)
		c.Assert(err, IsNil)
	}

	for _, volume := range fixture.lhVolumes {
		v, err := s.lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(v, NotNil)
		err = s.lhVolumeIndexer.Add(v)
		c.Assert(err, IsNil)
	}

	for _, replica := range fixture.lhReplicas {
		r, err := s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Create(context.TODO(), replica, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(r, NotNil)
		err = s.lhReplicaIndexer.Add(r)
		c.Assert(err, IsNil)
	}

	for _, setting := range fixture.lhSettings {
		set, err := s.lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(set, NotNil)
		err = s.lhSettingsIndexer.Add(set)
		c.Assert(err, IsNil)
	}

	for _, instanceManager := range fixture.lhInstanceManagers {
		im, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), instanceManager, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(im, NotNil)
		err = s.lhInstanceManagerIndexer.Add(im)
		c.Assert(err, IsNil)
	}

	for _, instanceManagerUpgrade := range fixture.lhInstanceManagerUpgrades {
		imu, err := s.lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), instanceManagerUpgrade, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(imu, NotNil)
		err = s.lhInstanceManagerUpgradeIndexer.Add(imu)
		c.Assert(err, IsNil)
	}

	for _, instanceManagerUpgradeControl := range fixture.lhInstanceManagerUpgradeControls {
		imuc, err := s.lhClient.LonghornV1beta2().InstanceManagerUpgradeControls(TestNamespace).Create(context.TODO(), instanceManagerUpgradeControl, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(imuc, NotNil)
		err = s.lhInstanceManagerUpgradeControlIndexer.Add(imuc)
		c.Assert(err, IsNil)
	}

	for _, orphan := range fixture.lhOrphans {
		o, err := s.lhClient.LonghornV1beta2().Orphans(TestNamespace).Create(context.TODO(), orphan, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(o, NotNil)
		err = s.lhOrphanIndexer.Add(o)
		c.Assert(err, IsNil)
	}

	for _, node := range fixture.nodes {
		n, err := s.kubeClient.CoreV1().Nodes().Create(context.TODO(), node, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(n, NotNil)
		err = s.nodeIndexer.Add(n)
		c.Assert(err, IsNil)
	}

	for _, pod := range fixture.pods {
		p, err := s.kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(p, NotNil)
		err = s.podIndexer.Add(p)
		c.Assert(err, IsNil)
	}
}

func newTestNodeController(lhClient *lhfake.Clientset, kubeClient *fake.Clientset, extensionsClient *apiextensionsfake.Clientset,
	informerFactories *util.InformerFactories, eventRecorder *record.FakeRecorder, controllerID string) (*NodeController, error) {
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	logger := logrus.StandardLogger()
	nc, err := NewNodeController(logger, ds, scheme.Scheme, kubeClient, TestNamespace, controllerID, TestInstanceManagerImage)
	if err != nil {
		return nil, err
	}
	nc.eventRecorder = eventRecorder
	nc.topologyLabelsChecker = fakeTopologyLabelsChecker

	enqueueNodeForMonitor := func(key string) {
		nc.queue.Add(key)
	}
	diskMonitor, err := monitor.NewFakeDiskMonitor(nc.logger, nc.ds, controllerID, enqueueNodeForMonitor)
	if err != nil {
		return nil, err
	}
	nc.diskMonitor = diskMonitor

	environmentCheckMonitor, err := monitor.NewFakeEnvironmentCheckMonitor(nc.logger, nc.ds, controllerID, enqueueNodeForMonitor)
	if err != nil {
		return nil, err
	}
	nc.environmentCheckMonitor = environmentCheckMonitor

	cpuPolicyCheckMonitor, err := monitor.NewFakeCPUPolicyCheckMonitor(nc.logger, nc.ds, controllerID, enqueueNodeForMonitor)
	if err != nil {
		return nil, err
	}
	nc.cpuPolicyCheckMonitor = cpuPolicyCheckMonitor

	for index := range nc.cacheSyncs {
		nc.cacheSyncs[index] = alwaysReady
	}
	return nc, nil
}

func fakeTopologyLabelsChecker(kubeClient clientset.Interface, vers string) (bool, error) {
	return false, nil
}

// ---------------------------------------------------------------------------
// Linked-clone eviction tests
// ---------------------------------------------------------------------------

// newSrcReplica returns a non-clone replica on the given node/disk.
func newSrcReplica(name, volumeName, nodeID, diskID string) *longhorn.Replica {
	return &longhorn.Replica{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: TestNamespace,
			Labels: map[string]string{
				types.LonghornNodeKey:     nodeID,
				types.LonghornDiskUUIDKey: diskID,
			},
		},
		Spec: longhorn.ReplicaSpec{
			InstanceSpec: longhorn.InstanceSpec{
				NodeID:     nodeID,
				VolumeName: volumeName,
			},
			DiskID: diskID,
		},
	}
}

// newCloneReplica returns a linked-clone replica whose source replica is srcName.
func newCloneReplica(name, volumeName, nodeID, diskID, srcName string) *longhorn.Replica {
	return &longhorn.Replica{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: TestNamespace,
			Labels: map[string]string{
				types.LonghornNodeKey:     nodeID,
				types.LonghornDiskUUIDKey: diskID,
				types.GetLonghornLabelKey(types.LonghornLabelLinkedCloneSrcReplica): srcName,
			},
		},
		Spec: longhorn.ReplicaSpec{
			InstanceSpec: longhorn.InstanceSpec{
				NodeID:     nodeID,
				VolumeName: volumeName,
			},
			DiskID:                    diskID,
			LinkedCloneSrcReplicaName: srcName,
		},
	}
}

func (s *NodeControllerSuite) TestLinkedCloneEviction(c *C) {
	// ----------------------------------------------------------------
	// Test 1 - Manual disk eviction: both evicted
	//
	// Disk EvictionRequested=true triggers shouldEvictReplica for every
	// replica on that disk regardless of drain policy or node cordoning.
	// ----------------------------------------------------------------
	{
		s.SetUpTest(c)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		disk := lhNode.Spec.Disks[TestDiskID1]
		disk.EvictionRequested = true
		lhNode.Spec.Disks[TestDiskID1] = disk
		lhNode.Status.DiskStatus[TestDiskID1].ScheduledReplica = map[string]int64{
			"src-replica": 0, "clone-replica": 0,
		}

		kubeNode := newKubernetesNode(TestNode1,
			corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)

		s.initTest(c, &NodeControllerFixture{
			lhNodes: map[string]*longhorn.Node{TestNode1: lhNode},
			lhReplicas: []*longhorn.Replica{
				newSrcReplica("src-replica", "src-volume", TestNode1, TestDiskID1),
				newCloneReplica("clone-replica", "clone-volume", TestNode1, TestDiskID1, "src-replica"),
			},
			lhSettings: map[string]*longhorn.Setting{
				string(types.SettingNameNodeDrainPolicy): newSetting(
					string(types.SettingNameNodeDrainPolicy),
					string(types.NodeDrainPolicyBlockIfContainsLastReplica)),
			},
			nodes: map[string]*corev1.Node{TestNode1: kubeNode},
		})

		err := s.controller.syncReplicaEvictionRequested(lhNode, kubeNode)
		c.Assert(err, IsNil)

		r, err := s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(
			context.TODO(), "src-replica", metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(r.Spec.EvictionRequested, Equals, true)

		r, err = s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(
			context.TODO(), "clone-replica", metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(r.Spec.EvictionRequested, Equals, true)
	}

	// ----------------------------------------------------------------
	// Test 2 - block-for-eviction + cordoned: both evicted
	//
	// NodeDrainPolicy=block-for-eviction and node is cordoned: every replica
	// including src and clone on the node is unconditionally evicted.
	// ----------------------------------------------------------------
	{
		s.SetUpTest(c)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		lhNode.Status.DiskStatus[TestDiskID1].ScheduledReplica = map[string]int64{
			"src-replica": 0, "clone-replica": 0,
		}

		kubeNode := newKubernetesNode(TestNode1,
			corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Spec.Unschedulable = true

		s.initTest(c, &NodeControllerFixture{
			lhNodes: map[string]*longhorn.Node{TestNode1: lhNode},
			lhReplicas: []*longhorn.Replica{
				newSrcReplica("src-replica", "src-volume", TestNode1, TestDiskID1),
				newCloneReplica("clone-replica", "clone-volume", TestNode1, TestDiskID1, "src-replica"),
			},
			lhSettings: map[string]*longhorn.Setting{
				string(types.SettingNameNodeDrainPolicy): newSetting(
					string(types.SettingNameNodeDrainPolicy),
					string(types.NodeDrainPolicyBlockForEviction)),
			},
			nodes: map[string]*corev1.Node{TestNode1: kubeNode},
		})

		err := s.controller.syncReplicaEvictionRequested(lhNode, kubeNode)
		c.Assert(err, IsNil)

		r, err := s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(
			context.TODO(), "src-replica", metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(r.Spec.EvictionRequested, Equals, true)

		r, err = s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(
			context.TODO(), "clone-replica", metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(r.Spec.EvictionRequested, Equals, true)
	}

	// ----------------------------------------------------------------
	// Test 3 - block-for-eviction-if-contains-last-replica + cordoned
	//          (both last): both evicted
	//
	// No IM/PDB objects are registered in the fixture, so
	// ListVolumePDBProtectedHealthyReplicasRO returns empty for every
	// volume -> hasPDBOnAnotherNode=false -> shouldEvictReplica=true.
	// Both src and clone are in ScheduledReplica and are treated as
	// "last healthy replica", so both are evicted by the main loop.
	// ----------------------------------------------------------------
	{
		s.SetUpTest(c)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		lhNode.Status.DiskStatus[TestDiskID1].ScheduledReplica = map[string]int64{
			"src-replica": 0, "clone-replica": 0,
		}

		kubeNode := newKubernetesNode(TestNode1,
			corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Spec.Unschedulable = true

		s.initTest(c, &NodeControllerFixture{
			lhNodes: map[string]*longhorn.Node{TestNode1: lhNode},
			lhReplicas: []*longhorn.Replica{
				newSrcReplica("src-replica", "src-volume", TestNode1, TestDiskID1),
				newCloneReplica("clone-replica", "clone-volume", TestNode1, TestDiskID1, "src-replica"),
			},
			lhSettings: map[string]*longhorn.Setting{
				string(types.SettingNameNodeDrainPolicy): newSetting(
					string(types.SettingNameNodeDrainPolicy),
					string(types.NodeDrainPolicyBlockForEvictionIfContainsLastReplica)),
			},
			nodes: map[string]*corev1.Node{TestNode1: kubeNode},
		})

		err := s.controller.syncReplicaEvictionRequested(lhNode, kubeNode)
		c.Assert(err, IsNil)

		r, err := s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(
			context.TODO(), "src-replica", metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(r.Spec.EvictionRequested, Equals, true)

		r, err = s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(
			context.TODO(), "clone-replica", metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(r.Spec.EvictionRequested, Equals, true)
	}
}

// TestAlignDiskSpecAndStatusRecordsConfiguredDiskPath covers longhorn/longhorn#13893:
// without the configured path in the status, a disk whose creation failed leaves
// nothing behind to identify the device that has to be released.
func (s *NodeControllerSuite) TestAlignDiskSpecAndStatusRecordsConfiguredDiskPath(c *C) {
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	node.Spec.Disks = map[string]longhorn.DiskSpec{
		TestDiskID1: {
			Type:            longhorn.DiskTypeBlock,
			Path:            "0000:05:00.0",
			DiskDriver:      longhorn.DiskDriverAuto,
			AllowScheduling: true,
		},
	}
	// A fresh disk starts with no recorded path, so the configured path must be
	// filled in before creation to identify the device on removal.
	node.Status.DiskStatus = map[string]*longhorn.DiskStatus{}

	s.controller.alignDiskSpecAndStatus(node)

	diskStatus, ok := node.Status.DiskStatus[TestDiskID1]
	c.Assert(ok, Equals, true)
	c.Assert(diskStatus.DiskPath, Equals, "0000:05:00.0")
}

// TestAlignDiskSpecAndStatusDropsRemovedDisks covers longhorn/longhorn#13893:
// a removed disk must not keep a status entry, since the node validator rejects
// every node update while the spec and the status disks disagree.
func (s *NodeControllerSuite) TestAlignDiskSpecAndStatusDropsRemovedDisks(c *C) {
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	node.Spec.Disks = map[string]longhorn.DiskSpec{}
	node.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		"block-disk": {
			Type:     longhorn.DiskTypeBlock,
			DiskPath: "0000:05:00.0",
		},
		"filesystem-disk": {
			Type:     longhorn.DiskTypeFilesystem,
			DiskPath: TestDefaultDataPath,
		},
	}

	// There is no running instance manager, so releasing the block device fails.
	s.controller.alignDiskSpecAndStatus(node)

	c.Assert(node.Status.DiskStatus, HasLen, 0)
}

func (s *NodeControllerSuite) TestAlignDiskSpecAndStatusDropsNilDiskStatus(c *C) {
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	node.Spec.Disks = map[string]longhorn.DiskSpec{}
	node.Status.DiskStatus = map[string]*longhorn.DiskStatus{"stale-disk": nil}

	s.controller.alignDiskSpecAndStatus(node)

	_, ok := node.Status.DiskStatus["stale-disk"]
	c.Assert(ok, Equals, false)
}

// TestAlignDiskSpecAndStatusKeepsFilesystemDiskUntouched guards the block-disk
// path recording from changing how filesystem-type disks are handled.
func (s *NodeControllerSuite) TestAlignDiskSpecAndStatusKeepsFilesystemDiskUntouched(c *C) {
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	specDiskPath := node.Spec.Disks[TestDiskID1].Path

	s.controller.alignDiskSpecAndStatus(node)

	diskStatus, ok := node.Status.DiskStatus[TestDiskID1]
	c.Assert(ok, Equals, true)
	c.Assert(diskStatus.Type, Equals, longhorn.DiskTypeFilesystem)
	c.Assert(diskStatus.DiskPath, Equals, specDiskPath)
	c.Assert(types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeReady).Status, Equals, longhorn.ConditionStatusTrue)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersDoesNotCreateDefaultV2IMDuringLiveUpgrade(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	oldIM := newInstanceManager(
		"old-v2-im",
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1,
		TestNode1,
		TestIP1,
		map[string]longhorn.InstanceProcess{
			TestEngineName: {
				Status: longhorn.InstanceProcessStatus{
					State: longhorn.InstanceStateRunning,
				},
			},
		},
		nil,
		nil,
		longhorn.DataEngineTypeV2,
		TestExtraInstanceManagerImage,
		false,
	)
	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode.Status.Capacity = corev1.ResourceList{
		corev1.ResourceName("hugepages-2Mi"): resource.MustParse("4096Mi"),
	}
	imu := newInstanceManagerUpgrade("upgrade-test-node", TestNode1, TestInstanceManagerImage, longhorn.InstanceManagerUpgradeStatePending)

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage):          newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameAllowInstanceManagerAutomaticUpgrade): newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"true"}`),
			string(types.SettingNameV1DataEngine):                         newSetting(string(types.SettingNameV1DataEngine), "false"),
			string(types.SettingNameV2DataEngine):                         newSetting(string(types.SettingNameV2DataEngine), "true"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			oldIM.Name: oldIM,
		},
		lhInstanceManagerUpgrades: map[string]*longhorn.InstanceManagerUpgrade{
			imu.Name: imu,
		},
		pods: map[string]*corev1.Pod{
			oldIM.Name: newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, oldIM.Name, TestNamespace, TestNode1),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: kubeNode,
		},
	}
	s.initTest(c, fixture)

	err := s.controller.syncInstanceManagers(node)
	c.Assert(err, IsNil)

	instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(instanceManagers.Items, HasLen, 1)
	c.Assert(instanceManagers.Items[0].Name, Equals, oldIM.Name)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersKeepsPodlessV2IMWhenAutomaticUpgradeDisabled(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	oldIM := newInstanceManager(
		"old-v2-im",
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1,
		TestNode1,
		TestIP1,
		nil,
		nil,
		nil,
		longhorn.DataEngineTypeV2,
		TestExtraInstanceManagerImage,
		false,
	)
	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode.Status.Capacity = corev1.ResourceList{
		corev1.ResourceName("hugepages-2Mi"): resource.MustParse("4096Mi"),
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage):          newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameAllowInstanceManagerAutomaticUpgrade): newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"false"}`),
			string(types.SettingNameV1DataEngine):                         newSetting(string(types.SettingNameV1DataEngine), "false"),
			string(types.SettingNameV2DataEngine):                         newSetting(string(types.SettingNameV2DataEngine), "true"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			oldIM.Name: oldIM,
		},
		nodes: map[string]*corev1.Node{
			TestNode1: kubeNode,
		},
	}
	s.initTest(c, fixture)

	err := s.controller.syncInstanceManagers(node)
	c.Assert(err, IsNil)

	instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(instanceManagers.Items, HasLen, 1)
	c.Assert(instanceManagers.Items[0].Name, Equals, oldIM.Name)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersDoesNotCreateDefaultV2IMForUnknownSourceDuringOfflineUpgrade(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	oldIM := newInstanceManager(
		"old-v2-im",
		longhorn.InstanceManagerStateUnknown,
		TestOwnerID1,
		TestNode1,
		TestIP1,
		nil,
		nil,
		nil,
		longhorn.DataEngineTypeV2,
		TestExtraInstanceManagerImage,
		false,
	)
	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode.Status.Capacity = corev1.ResourceList{
		corev1.ResourceName("hugepages-2Mi"): resource.MustParse("4096Mi"),
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage):          newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameAllowInstanceManagerAutomaticUpgrade): newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"false"}`),
			string(types.SettingNameV1DataEngine):                         newSetting(string(types.SettingNameV1DataEngine), "false"),
			string(types.SettingNameV2DataEngine):                         newSetting(string(types.SettingNameV2DataEngine), "true"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			oldIM.Name: oldIM,
		},
		nodes: map[string]*corev1.Node{
			TestNode1: kubeNode,
		},
	}
	s.initTest(c, fixture)

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(instanceManagers.Items, HasLen, 1)
	c.Assert(instanceManagers.Items[0].Name, Equals, oldIM.Name)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersReplacesPodBackedV2IMDuringOfflineUpgrade(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	oldIM := newInstanceManager(
		"old-v2-im",
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1,
		TestNode1,
		TestIP1,
		nil,
		nil,
		nil,
		longhorn.DataEngineTypeV2,
		TestExtraInstanceManagerImage,
		false,
	)
	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode.Status.Capacity = corev1.ResourceList{
		corev1.ResourceName("hugepages-2Mi"): resource.MustParse("4096Mi"),
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage):          newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameAllowInstanceManagerAutomaticUpgrade): newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"false"}`),
			string(types.SettingNameV1DataEngine):                         newSetting(string(types.SettingNameV1DataEngine), "false"),
			string(types.SettingNameV2DataEngine):                         newSetting(string(types.SettingNameV2DataEngine), "true"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			oldIM.Name: oldIM,
		},
		pods: map[string]*corev1.Pod{
			oldIM.Name: newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, oldIM.Name, TestNamespace, TestNode1),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: kubeNode,
		},
	}
	s.initTest(c, fixture)

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(instanceManagers.Items, HasLen, 1)
	c.Assert(instanceManagers.Items[0].Name, Not(Equals), oldIM.Name)
	c.Assert(instanceManagers.Items[0].Spec.Image, Equals, TestInstanceManagerImage)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersDoesNotCreateDefaultV2IMWithRunningInstancesDuringOfflineUpgrade(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	oldIM := newInstanceManager(
		"old-v2-im",
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1,
		TestNode1,
		TestIP1,
		map[string]longhorn.InstanceProcess{
			TestEngineName: {
				Status: longhorn.InstanceProcessStatus{
					State: longhorn.InstanceStateRunning,
				},
			},
		},
		nil,
		nil,
		longhorn.DataEngineTypeV2,
		TestExtraInstanceManagerImage,
		false,
	)
	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode.Status.Capacity = corev1.ResourceList{
		corev1.ResourceName("hugepages-2Mi"): resource.MustParse("4096Mi"),
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage):          newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameAllowInstanceManagerAutomaticUpgrade): newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"false"}`),
			string(types.SettingNameV1DataEngine):                         newSetting(string(types.SettingNameV1DataEngine), "false"),
			string(types.SettingNameV2DataEngine):                         newSetting(string(types.SettingNameV2DataEngine), "true"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			oldIM.Name: oldIM,
		},
		pods: map[string]*corev1.Pod{
			oldIM.Name: newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, oldIM.Name, TestNamespace, TestNode1),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: kubeNode,
		},
	}
	s.initTest(c, fixture)

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(instanceManagers.Items, HasLen, 1)
	c.Assert(instanceManagers.Items[0].Name, Equals, oldIM.Name)

	// A manager upgrade can update the default image before live upgrade is enabled.
	// Enabling it afterwards must keep the existing source IM as the only active V2 IM.
	automaticUpgradeSetting, err := s.lhClient.LonghornV1beta2().Settings(TestNamespace).Get(context.TODO(), string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), metav1.GetOptions{})
	c.Assert(err, IsNil)
	automaticUpgradeSetting.Value = `{"v2":"true"}`
	automaticUpgradeSetting, err = s.lhClient.LonghornV1beta2().Settings(TestNamespace).Update(context.TODO(), automaticUpgradeSetting, metav1.UpdateOptions{})
	c.Assert(err, IsNil)
	c.Assert(s.lhSettingsIndexer.Update(automaticUpgradeSetting), IsNil)

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	instanceManagers, err = s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(instanceManagers.Items, HasLen, 1)
	c.Assert(instanceManagers.Items[0].Name, Equals, oldIM.Name)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersPreservesPodBackedV2IMOverErroredIM(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	activeIM := newInstanceManager(
		"active-v2-im",
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1,
		TestNode1,
		TestIP1,
		nil,
		nil,
		nil,
		longhorn.DataEngineTypeV2,
		TestExtraInstanceManagerImage,
		false,
	)
	erroredIM := newInstanceManager(
		"errored-v2-im",
		longhorn.InstanceManagerStateError,
		TestOwnerID1,
		TestNode1,
		"",
		nil,
		nil,
		nil,
		longhorn.DataEngineTypeV2,
		"stale-instance-manager-image",
		false,
	)
	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode.Status.Capacity = corev1.ResourceList{
		corev1.ResourceName("hugepages-2Mi"): resource.MustParse("4096Mi"),
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage):          newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameAllowInstanceManagerAutomaticUpgrade): newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"true"}`),
			string(types.SettingNameV1DataEngine):                         newSetting(string(types.SettingNameV1DataEngine), "false"),
			string(types.SettingNameV2DataEngine):                         newSetting(string(types.SettingNameV2DataEngine), "true"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			activeIM.Name:  activeIM,
			erroredIM.Name: erroredIM,
		},
		pods: map[string]*corev1.Pod{
			activeIM.Name: newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, activeIM.Name, TestNamespace, TestNode1),
		},
		nodes: map[string]*corev1.Node{
			TestNode1: kubeNode,
		},
	}
	s.initTest(c, fixture)

	c.Assert(s.controller.syncInstanceManagers(node), IsNil)
	instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(instanceManagers.Items, HasLen, 1)
	c.Assert(instanceManagers.Items[0].Name, Equals, activeIM.Name)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersCleansUpStoppedRedundantV2IM(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	stoppedIM := newInstanceManager(
		"stopped-v2-im",
		longhorn.InstanceManagerStateStopped,
		TestOwnerID1,
		TestNode1,
		"",
		nil,
		nil,
		nil,
		longhorn.DataEngineTypeV2,
		TestExtraInstanceManagerImage,
		false,
	)
	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode.Status.Capacity = corev1.ResourceList{
		corev1.ResourceName("hugepages-2Mi"): resource.MustParse("4096Mi"),
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode1: node,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameV1DataEngine):                newSetting(string(types.SettingNameV1DataEngine), "false"),
			string(types.SettingNameV2DataEngine):                newSetting(string(types.SettingNameV2DataEngine), "true"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			stoppedIM.Name: stoppedIM,
		},
		nodes: map[string]*corev1.Node{
			TestNode1: kubeNode,
		},
	}
	s.initTest(c, fixture)

	err := s.controller.syncInstanceManagers(node)
	c.Assert(err, IsNil)

	instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(instanceManagers.Items, HasLen, 1)
	c.Assert(instanceManagers.Items[0].Name, Not(Equals), stoppedIM.Name)
	c.Assert(instanceManagers.Items[0].Spec.Image, Equals, TestInstanceManagerImage)
	c.Assert(instanceManagers.Items[0].Spec.DataEngine, Equals, longhorn.DataEngineTypeV2)
}

func (s *NodeControllerSuite) TestSyncInstanceManagersKeepsV2IMOnOtherNodeDuringRollingLiveUpgrade(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	node := newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusUnknown, "")
	oldIM := newInstanceManager(
		"old-v2-im-other-node",
		longhorn.InstanceManagerStateRunning,
		TestOwnerID1,
		TestNode2,
		TestIP2,
		nil,
		nil,
		nil,
		longhorn.DataEngineTypeV2,
		TestExtraInstanceManagerImage,
		false,
	)
	imuc := &longhorn.InstanceManagerUpgradeControl{
		ObjectMeta: metav1.ObjectMeta{
			Name:      types.InstanceManagerUpgradeControlName,
			Namespace: TestNamespace,
		},
		Spec: longhorn.InstanceManagerUpgradeControlSpec{
			TargetImage: TestInstanceManagerImage,
		},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			CurrentNode: TestNode1,
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State: longhorn.NodeUpgradeStateInProgress,
				},
				TestNode2: {
					State: longhorn.NodeUpgradeStatePending,
				},
			},
		},
	}

	fixture := &NodeControllerFixture{
		lhNodes: map[string]*longhorn.Node{
			TestNode2: node,
		},
		lhSettings: map[string]*longhorn.Setting{
			string(types.SettingNameDefaultInstanceManagerImage): newDefaultInstanceManagerImageSetting(),
			string(types.SettingNameV1DataEngine):                newSetting(string(types.SettingNameV1DataEngine), "false"),
			string(types.SettingNameV2DataEngine):                newSetting(string(types.SettingNameV2DataEngine), "true"),
		},
		lhInstanceManagers: map[string]*longhorn.InstanceManager{
			oldIM.Name: oldIM,
		},
		lhInstanceManagerUpgradeControls: map[string]*longhorn.InstanceManagerUpgradeControl{
			imuc.Name: imuc,
		},
		nodes: map[string]*corev1.Node{
			TestNode2: newKubernetesNode(TestNode2, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue),
		},
	}
	s.initTest(c, fixture)

	err := s.controller.syncInstanceManagers(node)
	c.Assert(err, IsNil)

	instanceManagers, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(instanceManagers.Items, HasLen, 1)
	c.Assert(instanceManagers.Items[0].Name, Equals, oldIM.Name)
}

// TestSyncDiskStatusKeepsUnmountedDiskUUID covers longhorn/longhorn#14102: after a node reboot the disk may not be
// mounted yet. The disk must keep its recorded UUID, so only Ready reports the problem and the disk is recognized as
// the same disk once it is mounted.
func (s *NodeControllerSuite) TestSyncDiskStatusKeepsUnmountedDiskUUID(c *C) {
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	node.Spec.Disks = map[string]longhorn.DiskSpec{
		TestDiskID1: {Type: longhorn.DiskTypeFilesystem, Path: TestDefaultDataPath, AllowScheduling: true},
	}
	node.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {Type: longhorn.DiskTypeFilesystem, DiskUUID: TestDiskID1, DiskPath: TestDefaultDataPath},
	}
	collected := map[string]*monitor.CollectedDiskInfo{
		TestDiskID1: monitor.NewDiskInfo(TestDiskID1, TestDiskID1, TestDefaultDataPath, longhorn.DiskDriverNone, false, nil,
			map[string]string{}, TestInstanceManagerName, string(longhorn.DiskConditionReasonDiskFilesystemChanged), "disk config file not found"),
	}

	err := s.controller.syncDiskStatus(node, collected)
	c.Assert(err, IsNil)

	diskStatus := node.Status.DiskStatus[TestDiskID1]
	c.Assert(diskStatus.DiskUUID, Equals, TestDiskID1)
	ready := types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeReady)
	c.Assert(ready.Status, Equals, longhorn.ConditionStatusFalse)
	c.Assert(ready.Reason, Equals, string(longhorn.DiskConditionReasonDiskFilesystemChanged))
}

// TestMarkAllDisksNotReadyKeepsDiskUUID covers longhorn/longhorn#14102: a node going down must only flip Ready and
// Schedulable. The recorded disk UUID identifies the disk and a reboot does not change it.
func (s *NodeControllerSuite) TestMarkAllDisksNotReadyKeepsDiskUUID(c *C) {
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonKubernetesNodeNotReady))
	node.Status.DiskStatus = map[string]*longhorn.DiskStatus{
		TestDiskID1: {
			DiskUUID: TestDiskID1,
			DiskPath: TestDefaultDataPath,
			Conditions: []longhorn.Condition{
				newNodeCondition(longhorn.DiskConditionTypeReady, longhorn.ConditionStatusTrue, ""),
			},
		},
	}

	s.controller.markAllDisksNotReadyWhenNodeNotReady(node)

	diskStatus := node.Status.DiskStatus[TestDiskID1]
	c.Assert(types.GetCondition(diskStatus.Conditions, longhorn.DiskConditionTypeReady).Status, Equals, longhorn.ConditionStatusFalse)
	c.Assert(diskStatus.DiskUUID, Equals, TestDiskID1)
}

func TestNodeDiskRecoveryDoesNotUpdateBackingImageManagers(t *testing.T) {
	for _, tc := range []struct {
		name         string
		recordedUUID bool
		ready        longhorn.ConditionStatus
		reason       string
		collected    *monitor.CollectedDiskInfo
		readyAfter   longhorn.ConditionStatus
	}{
		{name: "filesystem drift recovery", recordedUUID: true, ready: longhorn.ConditionStatusFalse, reason: string(longhorn.DiskConditionReasonDiskFilesystemChanged), readyAfter: longhorn.ConditionStatusTrue},
		{name: "node recovery", recordedUUID: true, ready: longhorn.ConditionStatusFalse, reason: string(longhorn.DiskConditionReasonNodeNotReady), readyAfter: longhorn.ConditionStatusTrue},
		{name: "unknown readiness recovery", recordedUUID: true, ready: longhorn.ConditionStatusUnknown, readyAfter: longhorn.ConditionStatusTrue},
		{name: "already ready", recordedUUID: true, ready: longhorn.ConditionStatusTrue, readyAfter: longhorn.ConditionStatusTrue},
		{name: "first initialization", ready: longhorn.ConditionStatusFalse, readyAfter: longhorn.ConditionStatusTrue},
		{name: "still unavailable", recordedUUID: true, ready: longhorn.ConditionStatusFalse, readyAfter: longhorn.ConditionStatusFalse,
			collected: monitor.NewDiskInfo(TestDiskID1, TestDiskID1, TestDefaultDataPath, longhorn.DiskDriverNone, false, nil,
				map[string]string{}, TestInstanceManagerName, string(longhorn.DiskConditionReasonDiskFilesystemChanged), "disk config missing")},
		{name: "replacement UUID rejected", recordedUUID: true, ready: longhorn.ConditionStatusFalse, readyAfter: longhorn.ConditionStatusFalse,
			collected: monitor.NewDiskInfo(TestDiskID1, "replacement-uuid", TestDefaultDataPath, longhorn.DiskDriverNone, false,
				&lhtypes.DiskStat{DiskID: "test-fsid", StorageMaximum: 100 << 30, StorageAvailable: 90 << 30, Type: "ext4"},
				map[string]string{}, TestInstanceManagerName, "", "")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newStartingAtFixture(t)
			nc := &NodeController{
				baseController: newBaseController("test-node-disk-recovery", logrus.StandardLogger()),
				ds:             f.ds,
				eventRecorder:  record.NewFakeRecorder(100),
				scheduler:      scheduler.NewReplicaScheduler(f.ds),
			}
			t.Cleanup(nc.queue.ShutDown)
			node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
			node.Spec.Disks = map[string]longhorn.DiskSpec{
				TestDiskID1: {Type: longhorn.DiskTypeFilesystem, Path: TestDefaultDataPath, AllowScheduling: true},
			}
			node.Status.DiskStatus = map[string]*longhorn.DiskStatus{
				TestDiskID1: {
					Type: longhorn.DiskTypeFilesystem, DiskUUID: TestDiskID1, DiskPath: TestDefaultDataPath,
					Conditions: []longhorn.Condition{
						{Type: longhorn.DiskConditionTypeReady, Status: tc.ready, Reason: tc.reason},
					},
				},
			}
			if !tc.recordedUUID {
				node.Status.DiskStatus[TestDiskID1].DiskUUID = ""
			}
			bims := f.factories.LhInformerFactory.Longhorn().V1beta2().BackingImageManagers().Informer().GetIndexer()
			bim := &longhorn.BackingImageManager{
				Name: TestDiskID1, Namespace: TestNamespace,
				Labels: types.GetBackingImageManagerLabels(TestNode1, TestDiskID1),
				Spec:   longhorn.BackingImageManagerSpec{NodeID: TestNode1, DiskUUID: TestDiskID1, DiskPath: TestDefaultDataPath},
			}
			require.NoError(t, f.lh.Tracker().Add(bim))
			require.NoError(t, bims.Add(bim.DeepCopy()))
			collected := tc.collected
			if collected == nil {
				collected = monitor.NewDiskInfo(TestDiskID1, TestDiskID1, TestDefaultDataPath, longhorn.DiskDriverNone, false,
					&lhtypes.DiskStat{DiskID: "test-fsid", StorageMaximum: 100 << 30, StorageAvailable: 90 << 30, Type: "ext4"}, map[string]string{}, TestInstanceManagerName, "", "")
			}

			require.NoError(t, nc.syncDiskStatus(node, map[string]*monitor.CollectedDiskInfo{TestDiskID1: collected}))
			require.Equal(t, tc.readyAfter, types.GetCondition(node.Status.DiskStatus[TestDiskID1].Conditions, longhorn.DiskConditionTypeReady).Status)
			require.Equal(t, TestDiskID1, node.Status.DiskStatus[TestDiskID1].DiskUUID)
			require.Empty(t, f.lh.Actions(), "the node controller must not write backing image managers on disk recovery")
			require.Empty(t, f.kube.Actions(), "the node controller must not recreate pods")
		})
	}
}

func newVolumeWithDataLocality(name string, dataLocality longhorn.DataLocality) *longhorn.Volume {
	return &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: TestNamespace,
		},
		Spec: longhorn.VolumeSpec{
			NumberOfReplicas: 1,
			DataLocality:     dataLocality,
			DataEngine:       longhorn.DataEngineTypeV1,
		},
	}
}

func (s *NodeControllerSuite) TestStrictLocalReplicaEviction(c *C) {
	strictLocalVolume := newVolumeWithDataLocality("strict-local-volume", longhorn.DataLocalityStrictLocal)
	normalVolume := newVolumeWithDataLocality("normal-volume", longhorn.DataLocalityDisabled)

	newFixture := func(drainPolicy types.NodeDrainPolicy, cordoned, nodeEvictionRequested bool) (*NodeControllerFixture, *longhorn.Node, *corev1.Node) {
		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		lhNode.Spec.EvictionRequested = nodeEvictionRequested
		lhNode.Status.DiskStatus[TestDiskID1].ScheduledReplica = map[string]int64{
			"strict-local-replica": 0, "normal-replica": 0,
		}

		kubeNode := newKubernetesNode(TestNode1,
			corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Spec.Unschedulable = cordoned

		return &NodeControllerFixture{
			lhNodes:   map[string]*longhorn.Node{TestNode1: lhNode},
			lhVolumes: []*longhorn.Volume{strictLocalVolume, normalVolume},
			lhReplicas: []*longhorn.Replica{
				newSrcReplica("strict-local-replica", strictLocalVolume.Name, TestNode1, TestDiskID1),
				newSrcReplica("normal-replica", normalVolume.Name, TestNode1, TestDiskID1),
			},
			lhSettings: map[string]*longhorn.Setting{
				string(types.SettingNameNodeDrainPolicy): newSetting(
					string(types.SettingNameNodeDrainPolicy), string(drainPolicy)),
				string(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain): newSetting(
					string(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain), "true"),
			},
			nodes: map[string]*corev1.Node{TestNode1: kubeNode},
		}, lhNode, kubeNode
	}

	assertEvictionRequested := func(replicaName string, expected bool) {
		r, err := s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(
			context.TODO(), replicaName, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(r.Spec.EvictionRequested, Equals, expected)
	}

	// No PDB is registered, so both replicas count as last replicas.
	{
		s.SetUpTest(c)
		fixture, lhNode, kubeNode := newFixture(types.NodeDrainPolicyBlockForEvictionIfContainsLastReplica, true, false)
		s.initTest(c, fixture)

		c.Assert(s.controller.syncReplicaEvictionRequested(lhNode, kubeNode), IsNil)

		assertEvictionRequested("strict-local-replica", false)
		assertEvictionRequested("normal-replica", true)
	}

	{
		s.SetUpTest(c)
		fixture, lhNode, kubeNode := newFixture(types.NodeDrainPolicyBlockForEviction, true, false)
		s.initTest(c, fixture)

		c.Assert(s.controller.syncReplicaEvictionRequested(lhNode, kubeNode), IsNil)

		assertEvictionRequested("strict-local-replica", false)
		assertEvictionRequested("normal-replica", true)
	}

	// A manual node eviction request takes precedence over the drain policy.
	{
		s.SetUpTest(c)
		fixture, lhNode, kubeNode := newFixture(types.NodeDrainPolicyBlockForEvictionIfContainsLastReplica, false, true)
		s.initTest(c, fixture)

		c.Assert(s.controller.syncReplicaEvictionRequested(lhNode, kubeNode), IsNil)

		assertEvictionRequested("strict-local-replica", true)
		assertEvictionRequested("normal-replica", true)
	}
}

func (s *NodeControllerSuite) TestStrictLocalReplicaEvictionSkipDisabled(c *C) {
	strictLocalVolume := newVolumeWithDataLocality("strict-local-volume", longhorn.DataLocalityStrictLocal)

	for _, drainPolicy := range []types.NodeDrainPolicy{
		types.NodeDrainPolicyBlockForEviction,
		types.NodeDrainPolicyBlockForEvictionIfContainsLastReplica,
	} {
		s.SetUpTest(c)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		lhNode.Status.DiskStatus[TestDiskID1].ScheduledReplica = map[string]int64{"strict-local-replica": 0}

		kubeNode := newKubernetesNode(TestNode1,
			corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Spec.Unschedulable = true

		s.initTest(c, &NodeControllerFixture{
			lhNodes:   map[string]*longhorn.Node{TestNode1: lhNode},
			lhVolumes: []*longhorn.Volume{strictLocalVolume},
			lhReplicas: []*longhorn.Replica{
				newSrcReplica("strict-local-replica", strictLocalVolume.Name, TestNode1, TestDiskID1),
			},
			lhSettings: map[string]*longhorn.Setting{
				string(types.SettingNameNodeDrainPolicy): newSetting(
					string(types.SettingNameNodeDrainPolicy), string(drainPolicy)),
				string(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain): newSetting(
					string(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain), "false"),
			},
			nodes: map[string]*corev1.Node{TestNode1: kubeNode},
		})

		c.Assert(s.controller.syncReplicaEvictionRequested(lhNode, kubeNode), IsNil)

		r, err := s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(
			context.TODO(), "strict-local-replica", metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(r.Spec.EvictionRequested, Equals, true, Commentf("drain policy %v", drainPolicy))
	}
}

// The event reason tells whether the eviction was cancelled by the skip setting or by the drain policy.
func (s *NodeControllerSuite) TestStrictLocalReplicaEvictionSkipPolicies(c *C) {
	strictLocalVolume := newVolumeWithDataLocality("strict-local-volume", longhorn.DataLocalityStrictLocal)

	testCases := map[types.NodeDrainPolicy]string{
		types.NodeDrainPolicyBlockIfContainsLastReplica: constant.EventReasonEvictionSkipped,
		types.NodeDrainPolicyAllowIfReplicaIsStopped:    constant.EventReasonEvictionCanceled,
		types.NodeDrainPolicyAlwaysAllow:                constant.EventReasonEvictionCanceled,
	}

	for drainPolicy, expectedReason := range testCases {
		s.SetUpTest(c)

		lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		lhNode.Status.DiskStatus[TestDiskID1].ScheduledReplica = map[string]int64{"strict-local-replica": 0}

		kubeNode := newKubernetesNode(TestNode1,
			corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Spec.Unschedulable = true

		replica := newSrcReplica("strict-local-replica", strictLocalVolume.Name, TestNode1, TestDiskID1)
		replica.Spec.EvictionRequested = true

		s.initTest(c, &NodeControllerFixture{
			lhNodes:    map[string]*longhorn.Node{TestNode1: lhNode},
			lhVolumes:  []*longhorn.Volume{strictLocalVolume},
			lhReplicas: []*longhorn.Replica{replica},
			lhSettings: map[string]*longhorn.Setting{
				string(types.SettingNameNodeDrainPolicy): newSetting(
					string(types.SettingNameNodeDrainPolicy), string(drainPolicy)),
				string(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain): newSetting(
					string(types.SettingNameSkipStrictLocalVolumeEvictionOnNodeDrain), "true"),
			},
			nodes: map[string]*corev1.Node{TestNode1: kubeNode},
		})

		c.Assert(s.controller.syncReplicaEvictionRequested(lhNode, kubeNode), IsNil)

		r, err := s.lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(
			context.TODO(), "strict-local-replica", metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(r.Spec.EvictionRequested, Equals, false, Commentf("drain policy %v", drainPolicy))

		events := []string{}
		for len(s.eventRecorder.Events) > 0 {
			events = append(events, <-s.eventRecorder.Events)
		}
		c.Assert(events, HasLen, 1, Commentf("drain policy %v", drainPolicy))
		c.Assert(strings.HasPrefix(events[0], corev1.EventTypeNormal+" "+expectedReason+" "), Equals, true,
			Commentf("drain policy %v, event %v", drainPolicy, events[0]))
	}
}

// TestSyncOrphansKeepsOrphansOfDiskWithUnknownDataStores covers longhorn/longhorn#14680: a disk whose replica data
// stores are unknown, because the disk is not ready or the lookup failed, must not have its orphans treated as gone.
// Deleting such an orphan while DataCleanable is True also deletes its replica data.
func TestSyncOrphansKeepsOrphansOfDiskWithUnknownDataStores(t *testing.T) {
	stat := &lhtypes.DiskStat{DiskID: "test-fsid", StorageMaximum: 100 << 30, StorageAvailable: 90 << 30, Type: "ext4"}
	for _, tc := range []struct {
		name      string
		collected *monitor.CollectedDiskInfo
		deleted   bool
	}{
		{name: "ready disk without the orphaned data store", deleted: true,
			collected: monitor.NewDiskInfo(TestDiskID1, TestDiskID1, TestDefaultDataPath, longhorn.DiskDriverNone, false, stat,
				map[string]string{}, TestInstanceManagerName, "", "")},
		{name: "ready disk with the orphaned data store",
			collected: monitor.NewDiskInfo(TestDiskID1, TestDiskID1, TestDefaultDataPath, longhorn.DiskDriverNone, false, stat,
				map[string]string{monitor.TestOrphanedReplicaDirectoryName: ""}, TestInstanceManagerName, "", "")},
		{name: "ready disk whose data store lookup failed",
			collected: monitor.NewDiskInfo(TestDiskID1, TestDiskID1, TestDefaultDataPath, longhorn.DiskDriverNone, false, stat,
				nil, TestInstanceManagerName, "", "")},
		{name: "not ready disk",
			collected: monitor.NewDiskInfo(TestDiskID1, TestDiskID1, TestDefaultDataPath, longhorn.DiskDriverNone, false, nil,
				map[string]string{}, TestInstanceManagerName, string(longhorn.DiskConditionReasonNoDiskInfo), "disk config missing")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newStartingAtFixture(t)
			nc := &NodeController{
				baseController: newBaseController("test-sync-orphans", logrus.StandardLogger()),
				ds:             f.ds,
				controllerID:   TestNode1,
				eventRecorder:  record.NewFakeRecorder(100),
			}
			t.Cleanup(nc.queue.ShutDown)
			orphan := DefaultOrphanTestNode1.DeepCopy()
			orphan.Labels = types.GetOrphanLabelsForOrphanedDirectory(TestNode1, TestDiskID1)
			orphan.Status.Conditions = []longhorn.Condition{
				{Type: longhorn.OrphanConditionTypeDataCleanable, Status: longhorn.ConditionStatusTrue},
			}
			require.NoError(t, f.lh.Tracker().Add(orphan))
			require.NoError(t, f.factories.LhInformerFactory.Longhorn().V1beta2().Orphans().Informer().GetIndexer().Add(orphan.DeepCopy()))
			node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")

			require.NoError(t, nc.syncOrphans(node, map[string]*monitor.CollectedDiskInfo{TestDiskID1: tc.collected}))

			_, err := f.lh.LonghornV1beta2().Orphans(TestNamespace).Get(context.TODO(), orphan.Name, metav1.GetOptions{})
			if tc.deleted {
				require.True(t, apierrors.IsNotFound(err), "the orphan of a data store gone from a ready disk must be deleted")
				return
			}
			require.NoError(t, err, "the orphan must be kept")
		})
	}
}

func (s *NodeControllerSuite) TestSyncV2InstanceManagerInitiatorOnly(c *C) {
	runningEF := map[string]longhorn.InstanceProcess{TestVolumeName + "-ef": {Status: longhorn.InstanceProcessStatus{State: longhorn.InstanceStateRunning}}}

	testCases := map[string]struct {
		labeled         bool
		blockDisk       bool
		imInitiatorOnly bool
		imState         longhorn.InstanceManagerState
		imEFs           map[string]longhorn.InstanceProcess
		efCRRunning     bool
		// startingEngine puts an engine on the node that no instance manager reports yet.
		startingEngine bool
		upgrading      bool
		expected       bool
	}{
		"label switches an empty running IM":             {labeled: true, imState: longhorn.InstanceManagerStateRunning, expected: true},
		"upgrade of the node keeps the mode":             {labeled: true, imState: longhorn.InstanceManagerStateRunning, upgrading: true, expected: false},
		"label removal switches an empty running IM":     {labeled: false, imInitiatorOnly: true, imState: longhorn.InstanceManagerStateRunning, expected: false},
		"IM reporting an instance keeps its mode":        {labeled: true, imState: longhorn.InstanceManagerStateRunning, imEFs: runningEF, expected: false},
		"IM held engine frontend keeps its mode":         {labeled: true, imState: longhorn.InstanceManagerStateRunning, efCRRunning: true, expected: false},
		"engine about to start keeps the mode":           {labeled: true, imState: longhorn.InstanceManagerStateRunning, startingEngine: true, expected: false},
		"IM not running keeps its mode":                  {labeled: true, imState: longhorn.InstanceManagerStateError, expected: false},
		"label removal keeps a restarting IM's mode":     {labeled: false, imInitiatorOnly: true, imState: longhorn.InstanceManagerStateStarting, expected: true},
		"label keeps an empty IM full with a block disk": {labeled: true, blockDisk: true, imState: longhorn.InstanceManagerStateRunning, expected: false},
		"block disk switches an empty IM back to full":   {labeled: true, blockDisk: true, imInitiatorOnly: true, imState: longhorn.InstanceManagerStateRunning, expected: false},
	}

	for name, tc := range testCases {
		c.Logf("testing %v", name)
		s.SetUpTest(c)

		node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		if tc.blockDisk {
			node.Spec.Disks["block-disk"] = longhorn.DiskSpec{Type: longhorn.DiskTypeBlock, Path: "/dev/vdb"}
		}
		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		if tc.labeled {
			kubeNode.Labels = map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}
		}
		im := newInstanceManager(TestInstanceManagerName, tc.imState, TestOwnerID1, TestNode1, TestIP1,
			nil, tc.imEFs, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		im.Spec.DataEngineSpec.V2.InitiatorOnly = tc.imInitiatorOnly

		s.initTest(c, &NodeControllerFixture{
			lhNodes:            map[string]*longhorn.Node{TestNode1: node},
			lhInstanceManagers: map[string]*longhorn.InstanceManager{im.Name: im},
			nodes:              map[string]*corev1.Node{TestNode1: kubeNode},
		})
		if tc.efCRRunning {
			ef := &longhorn.EngineFrontend{
				ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName + "-ef", Namespace: TestNamespace},
				Status: longhorn.EngineFrontendStatus{InstanceStatus: longhorn.InstanceStatus{
					CurrentState: longhorn.InstanceStateRunning, InstanceManagerName: im.Name}},
			}
			c.Assert(s.informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer().Add(ef), IsNil)
		}

		if tc.startingEngine {
			e := newEngine(TestEngineName, "", "", TestNode1, "", 0, false, longhorn.InstanceStateStopped, longhorn.InstanceStateRunning)
			e.Spec.DataEngine = longhorn.DataEngineTypeV2
			e.Labels[types.LonghornNodeKey] = TestNode1
			c.Assert(s.informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer().Add(e), IsNil)
		}

		if tc.upgrading {
			imu := newInstanceManagerUpgrade("imu", TestNode1, "new-image", longhorn.InstanceManagerUpgradeStatePending)
			c.Assert(s.informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer().Add(imu), IsNil)
		}

		c.Assert(s.controller.syncV2InstanceManagerInitiatorOnly(node, kubeNode), IsNil)

		updated, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(updated.Spec.DataEngineSpec.V2.InitiatorOnly, Equals, tc.expected, Commentf("case=%s", name))
	}
}

func (s *NodeControllerSuite) TestCreateV2InstanceManagerFollowsInitiatorOnlyLabel(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	for _, tc := range []struct {
		labeled   bool
		blockDisk bool
		expected  bool
	}{
		{labeled: false, expected: false},
		{labeled: true, expected: true},
		{labeled: true, blockDisk: true, expected: false},
	} {
		labeled := tc.labeled
		s.SetUpTest(c)
		node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		if tc.blockDisk {
			node.Spec.Disks["block-disk"] = longhorn.DiskSpec{Type: longhorn.DiskTypeBlock, Path: "/dev/vdb"}
		}
		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		if labeled {
			kubeNode.Labels = map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}
		}
		s.initTest(c, &NodeControllerFixture{
			lhNodes: map[string]*longhorn.Node{TestNode1: node},
			nodes:   map[string]*corev1.Node{TestNode1: kubeNode},
		})

		im, err := s.controller.createInstanceManager(node, "v2-im", TestInstanceManagerImage, longhorn.InstanceManagerTypeAllInOne, longhorn.DataEngineTypeV2)
		c.Assert(err, IsNil)
		c.Assert(im.Spec.DataEngineSpec.V2.InitiatorOnly, Equals, tc.expected, Commentf("%+v", tc))
	}
}

func (s *NodeControllerSuite) TestSyncInstanceManagersKeepsAwayInitiatorOnlyIMWithEngineFrontends(c *C) {
	oldSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = oldSkipListerCheck
	}()

	testCases := map[string]struct {
		imState          longhorn.InstanceManagerState
		instanceEFs      map[string]longhorn.InstanceProcess
		withPod          bool
		automaticUpgrade bool
		initiatorOnly    bool
		efCRRunning      bool
		expectedKeepsIM  bool
	}{
		"away with a held engine frontend": {
			imState: longhorn.InstanceManagerStateError, initiatorOnly: true, efCRRunning: true, expectedKeepsIM: true,
		},
		"away with a held engine frontend and automatic upgrade": {
			imState: longhorn.InstanceManagerStateError, automaticUpgrade: true, initiatorOnly: true, efCRRunning: true, expectedKeepsIM: true,
		},
		"running status left after the pod is gone and automatic upgrade": {
			imState: longhorn.InstanceManagerStateRunning, automaticUpgrade: true, initiatorOnly: true, efCRRunning: true, expectedKeepsIM: true,
			instanceEFs: map[string]longhorn.InstanceProcess{TestVolumeName + "-ef": {Status: longhorn.InstanceProcessStatus{State: longhorn.InstanceStateRunning}}},
		},
		"running and recovering a held engine frontend": {
			imState: longhorn.InstanceManagerStateRunning, withPod: true, initiatorOnly: true, efCRRunning: true, expectedKeepsIM: true,
			instanceEFs: map[string]longhorn.InstanceProcess{TestVolumeName + "-ef": {Status: longhorn.InstanceProcessStatus{State: "pending"}}},
		},
		"away without engine frontends": {
			imState: longhorn.InstanceManagerStateError, initiatorOnly: true,
		},
		"full mode away with an engine frontend": {
			imState: longhorn.InstanceManagerStateError, efCRRunning: true,
		},
	}
	for name, tc := range testCases {
		c.Logf("testing %v", name)
		s.SetUpTest(c)
		node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		oldIM := newInstanceManager("old-v2-im", tc.imState, TestOwnerID1, TestNode1, TestIP1,
			nil, tc.instanceEFs, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
		oldIM.Status.DataEngineStatus.V2.InitiatorOnly = tc.initiatorOnly
		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Status.Capacity = corev1.ResourceList{
			corev1.ResourceName("hugepages-2Mi"): resource.MustParse("4096Mi"),
		}
		pods := map[string]*corev1.Pod{}
		if tc.withPod {
			pods[oldIM.Name] = &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: oldIM.Name, Namespace: TestNamespace},
				Spec:       corev1.PodSpec{NodeName: TestNode1},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: TestIP1},
			}
		}
		automaticUpgrade := `{"v2":"false"}`
		if tc.automaticUpgrade {
			automaticUpgrade = `{"v2":"true"}`
		}

		s.initTest(c, &NodeControllerFixture{
			lhNodes: map[string]*longhorn.Node{TestNode1: node},
			lhSettings: map[string]*longhorn.Setting{
				string(types.SettingNameDefaultInstanceManagerImage):          newDefaultInstanceManagerImageSetting(),
				string(types.SettingNameAllowInstanceManagerAutomaticUpgrade): newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), automaticUpgrade),
				string(types.SettingNameV1DataEngine):                         newSetting(string(types.SettingNameV1DataEngine), "false"),
				string(types.SettingNameV2DataEngine):                         newSetting(string(types.SettingNameV2DataEngine), "true"),
			},
			lhInstanceManagers: map[string]*longhorn.InstanceManager{oldIM.Name: oldIM},
			pods:               pods,
			nodes:              map[string]*corev1.Node{TestNode1: kubeNode},
		})
		if tc.efCRRunning {
			ef := &longhorn.EngineFrontend{
				ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName + "-ef", Namespace: TestNamespace},
				Status: longhorn.EngineFrontendStatus{InstanceStatus: longhorn.InstanceStatus{
					CurrentState: longhorn.InstanceStateRunning, InstanceManagerName: oldIM.Name}},
			}
			c.Assert(s.informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer().Add(ef), IsNil)
		}

		c.Assert(s.controller.syncInstanceManagers(node), IsNil)

		ims, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).List(context.TODO(), metav1.ListOptions{})
		c.Assert(err, IsNil)
		names := []string{}
		for _, im := range ims.Items {
			names = append(names, im.Name)
		}
		if tc.expectedKeepsIM {
			c.Assert(names, DeepEquals, []string{oldIM.Name})
		} else {
			for _, n := range names {
				c.Assert(n, Not(Equals), oldIM.Name)
			}
		}
	}
}

func (s *NodeControllerSuite) TestSyncV2InstanceManagerInitiatorOnlyAttachRace(c *C) {
	const otherNode = "test-node-name-3"
	for name, tc := range map[string]struct {
		labeled, imInitiatorOnly                                bool
		volumeNodeID, volumeEngineNodeID, volumeMigrationNodeID string
		engineOnNode                                            bool
		engineIMName                                            string
		engineDesire                                            longhorn.InstanceState
		expected                                                bool
	}{
		"attach picked the node, engine not placed yet":  {labeled: true, volumeNodeID: TestNode1, engineDesire: longhorn.InstanceStateStopped, expected: false},
		"attach picked the node, engine on another node": {labeled: true, volumeNodeID: TestNode1, volumeEngineNodeID: TestNode2, engineDesire: longhorn.InstanceStateStopped, expected: false},
		"migration picked the node":                      {labeled: true, volumeNodeID: TestNode2, volumeMigrationNodeID: TestNode1, engineDesire: longhorn.InstanceStateStopped, expected: false},
		"volume attaching elsewhere":                     {labeled: true, volumeNodeID: TestNode2, volumeEngineNodeID: otherNode, engineDesire: longhorn.InstanceStateStopped, expected: true},
		"label removed after the engine failed to start": {labeled: false, imInitiatorOnly: true, volumeNodeID: TestNode1, engineOnNode: true, engineIMName: TestInstanceManagerName, engineDesire: longhorn.InstanceStateRunning, expected: false},
	} {
		c.Logf("testing %v", name)
		s.SetUpTest(c)

		node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		if tc.labeled {
			kubeNode.Labels = map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}
		}
		im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning, TestOwnerID1, TestNode1, TestIP1,
			nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		im.Spec.DataEngineSpec.V2.InitiatorOnly = tc.imInitiatorOnly
		s.initTest(c, &NodeControllerFixture{
			lhNodes:            map[string]*longhorn.Node{TestNode1: node},
			lhInstanceManagers: map[string]*longhorn.InstanceManager{im.Name: im},
			nodes:              map[string]*corev1.Node{TestNode1: kubeNode},
		})
		lhInformers := s.informerFactories.LhInformerFactory.Longhorn().V1beta2()

		v := newVolume(TestVolumeName, 1)
		v.Namespace = TestNamespace
		v.Spec.DataEngine = longhorn.DataEngineTypeV2
		v.Spec.NodeID = tc.volumeNodeID
		v.Spec.EngineNodeID = tc.volumeEngineNodeID
		v.Spec.MigrationNodeID = tc.volumeMigrationNodeID
		v.Status.State = longhorn.VolumeStateAttaching
		e := newEngine(TestEngineName, "", tc.engineIMName, "", "", 0, false, longhorn.InstanceStateStopped, tc.engineDesire)
		e.Spec.DataEngine = longhorn.DataEngineTypeV2
		if tc.engineOnNode {
			e.Spec.NodeID = TestNode1
			e.Labels[types.LonghornNodeKey] = TestNode1
		}
		c.Assert(lhInformers.Volumes().Informer().GetIndexer().Add(v), IsNil)
		c.Assert(lhInformers.Engines().Informer().GetIndexer().Add(e), IsNil)

		c.Assert(s.controller.syncV2InstanceManagerInitiatorOnly(node, kubeNode), IsNil)
		updated, err := s.lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(updated.Spec.DataEngineSpec.V2.InitiatorOnly, Equals, tc.expected, Commentf("case=%s", name))
	}
}
