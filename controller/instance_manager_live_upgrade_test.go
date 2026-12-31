package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	. "gopkg.in/check.v1"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	imrpc "github.com/longhorn/types/pkg/generated/imrpc"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func newInstanceManagerUpgrade(name, nodeID, targetImage string, state longhorn.InstanceManagerUpgradeState) *longhorn.InstanceManagerUpgrade {
	return &longhorn.InstanceManagerUpgrade{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: TestNamespace,
		},
		Spec: longhorn.InstanceManagerUpgradeSpec{
			NodeID:      nodeID,
			TargetImage: targetImage,
		},
		Status: longhorn.InstanceManagerUpgradeStatus{
			State: state,
		},
	}
}

func newTestInstanceManagerUpgradeController(lhClient *lhfake.Clientset, kubeClient *fake.Clientset, extensionsClient *apiextensionsfake.Clientset,
	informerFactories *util.InformerFactories, controllerID string) (*InstanceManagerUpgradeController, error) {
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	imuc, err := NewInstanceManagerUpgradeController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, TestNamespace, controllerID, util.NewAtomicCounter())
	if err != nil {
		return nil, err
	}
	imuc.eventRecorder = record.NewFakeRecorder(100)
	for i := range imuc.cacheSyncs {
		imuc.cacheSyncs[i] = alwaysReady
	}

	return imuc, nil
}

func newTestInstanceManagerUpgradeControlController(lhClient *lhfake.Clientset, kubeClient *fake.Clientset, extensionsClient *apiextensionsfake.Clientset,
	informerFactories *util.InformerFactories, controllerID string) (*InstanceManagerUpgradeControlController, error) {
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	imuc, err := NewInstanceManagerUpgradeControlController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, TestNamespace, controllerID)
	if err != nil {
		return nil, err
	}
	imuc.eventRecorder = record.NewFakeRecorder(100)
	for i := range imuc.cacheSyncs {
		imuc.cacheSyncs[i] = alwaysReady
	}

	return imuc, nil
}

func (s *TestSuite) TestGetNodeV2InstanceManager(c *C) {
	var err error
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	nodeIM := newInstanceManager("im-node", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	otherNodeIM := newInstanceManager("im-other-node", longhorn.InstanceManagerStateRunning, TestNode2, TestNode2, TestIP2, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	nodePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, nodeIM.Name, TestNamespace, TestNode1)
	otherNodePod := newPod(&corev1.PodStatus{PodIP: TestIP2, Phase: corev1.PodRunning}, otherNodeIM.Name, TestNamespace, TestNode2)

	stopCh := make(chan struct{})
	defer close(stopCh)
	informerFactories.Start(stopCh)

	for _, im := range []*longhorn.InstanceManager{nodeIM, otherNodeIM} {
		_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
	}
	for _, pod := range []*corev1.Pod{nodePod, otherNodePod} {
		_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = pIndexer.Add(pod)
		c.Assert(err, IsNil)
	}
	c.Assert(cache.WaitForCacheSync(stopCh, ds.InstanceManagerInformer.HasSynced), Equals, true)

	selected, err := ds.GetNodeV2InstanceManagerRO(TestNode1)
	c.Assert(err, IsNil)
	c.Assert(selected, NotNil)
	c.Assert(selected.Name, Equals, nodeIM.Name)
	_ = imIndexer
}

func (s *TestSuite) TestValidateNodeSupportsLiveUpgradeRejectsShardedVolume(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	shardIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Shards().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Spec.DataLayout.Type = longhorn.VolumeDataLayoutTypeSharded
	volume.Status.State = longhorn.VolumeStateAttached
	volume.Status.CurrentNodeID = TestNode2
	volume.Status.CurrentEngineNodeID = TestNode2
	c.Assert(volumeIndexer.Add(volume), IsNil)
	shard := &longhorn.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-shard",
			Namespace: TestNamespace,
			Labels: map[string]string{
				types.LonghornNodeKey:     TestNode1,
				types.LonghornLabelVolume: volume.Name,
			},
		},
		Spec: longhorn.ShardSpec{NodeID: TestNode1},
	}
	c.Assert(shardIndexer.Add(shard), IsNil)

	err = imuc.validateNodeSupportsLiveUpgrade(TestNode1)
	c.Assert(errors.Is(err, errUpgradeUnsupported), Equals, true)
	c.Assert(err.Error(), Matches, ".*sharded volume.*not supported for live upgrade")
}

func (s *TestSuite) TestGetNodeV2InstanceManagerPrefersRunningSourceIM(c *C) {
	var err error
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 30*time.Second)

	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	sourceIM := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	newDefaultIM := newInstanceManager("im-new-default", longhorn.InstanceManagerStateUpgrading, TestNode1, TestNode1, "", nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	sourcePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, sourceIM.Name, TestNamespace, TestNode1)

	stopCh := make(chan struct{})
	defer close(stopCh)
	informerFactories.Start(stopCh)

	for _, im := range []*longhorn.InstanceManager{sourceIM, newDefaultIM} {
		_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
	}
	_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), sourcePod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = pIndexer.Add(sourcePod)
	c.Assert(err, IsNil)
	c.Assert(cache.WaitForCacheSync(stopCh, ds.InstanceManagerInformer.HasSynced), Equals, true)

	selected, err := ds.GetNodeV2InstanceManagerRO(TestNode1)
	c.Assert(err, IsNil)
	c.Assert(selected, NotNil)
	c.Assert(selected.Name, Equals, sourceIM.Name)
}

func (s *TestSuite) TestPickNextPendingNodeSkipsNodeUsingTargetImage(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	staleIM := newInstanceManager("im-stale", longhorn.InstanceManagerStateStopped, TestNode1, TestNode1, "", nil, nil, nil,
		longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	activeIM := newInstanceManager("im-active", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil,
		longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	activePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, activeIM.Name, TestNamespace, TestNode1)

	c.Assert(imIndexer.Add(staleIM), IsNil)
	c.Assert(imIndexer.Add(activeIM), IsNil)
	c.Assert(pIndexer.Add(activePod), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {State: longhorn.NodeUpgradeStatePending},
			},
		},
	}

	c.Assert(control.pickNextPendingNode(imuc), Equals, "")
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStatePending)
}

func (s *TestSuite) TestPickNextPendingNodeRestartsCompletedNodeWhenPreviousIMUIsMissing(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	activeIM := newInstanceManager("im-active", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil,
		longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	activePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, activeIM.Name, TestNamespace, TestNode1)
	c.Assert(imIndexer.Add(activeIM), IsNil)
	c.Assert(pIndexer.Add(activePod), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State:   longhorn.NodeUpgradeStateCompleted,
					IMUName: "deleted-imu",
				},
			},
		},
	}

	c.Assert(control.pickNextPendingNode(imuc), Equals, TestNode1)
	info := imuc.Status.Nodes[TestNode1]
	c.Assert(info.State, Equals, longhorn.NodeUpgradeStatePending)
}

func (s *TestSuite) TestPickNextPendingNodeRestartsFailedNodeWhenPreviousIMUIsMissing(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	activeIM := newInstanceManager("im-active", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil,
		longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	activePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, activeIM.Name, TestNamespace, TestNode1)
	c.Assert(imIndexer.Add(activeIM), IsNil)
	c.Assert(pIndexer.Add(activePod), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State:      longhorn.NodeUpgradeStateFailed,
					IMUName:    "deleted-imu",
					RetryCount: imucMaxNodeRetries,
				},
			},
		},
	}

	c.Assert(control.pickNextPendingNode(imuc), Equals, TestNode1)
	info := imuc.Status.Nodes[TestNode1]
	c.Assert(info.State, Equals, longhorn.NodeUpgradeStatePending)
	c.Assert(info.IMUName, Equals, "")
	c.Assert(info.RetryCount, Equals, 0)
}

func (s *TestSuite) TestPickNextPendingNodePrioritizesEngineNode(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	engineIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imNode1 := newInstanceManager("im-node-1", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil,
		longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	imNode2 := newInstanceManager("im-node-2", longhorn.InstanceManagerStateRunning, TestNode2, TestNode2, TestIP2, nil, nil, nil,
		longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	podNode1 := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, imNode1.Name, TestNamespace, TestNode1)
	podNode2 := newPod(&corev1.PodStatus{PodIP: TestIP2, Phase: corev1.PodRunning}, imNode2.Name, TestNamespace, TestNode2)
	engine := &longhorn.Engine{
		ObjectMeta: metav1.ObjectMeta{Name: "engine-on-node-2", Namespace: TestNamespace},
		Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{
			NodeID:     TestNode2,
			DataEngine: longhorn.DataEngineTypeV2,
		}},
	}

	for _, im := range []*longhorn.InstanceManager{imNode1, imNode2} {
		c.Assert(imIndexer.Add(im), IsNil)
	}
	for _, pod := range []*corev1.Pod{podNode1, podNode2} {
		c.Assert(pIndexer.Add(pod), IsNil)
	}
	c.Assert(engineIndexer.Add(engine), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {State: longhorn.NodeUpgradeStatePending},
				TestNode2: {State: longhorn.NodeUpgradeStatePending},
			},
		},
	}

	c.Assert(control.pickNextPendingNode(imuc), Equals, TestNode2)
}

func (s *TestSuite) TestSelectTemporaryNodeRequiresActiveRWReplica(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	engineIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
	replicaIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	volume := newVolume(TestVolumeName, 2)
	engine := newEngineForVolume(volume)
	engine.Namespace = TestNamespace
	engine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}

	sourceReplica := newReplicaForVolume(volume, engine, TestNode1, TestDiskID1)
	sourceReplica.Namespace = TestNamespace
	candidateReplica := newReplicaForVolume(volume, engine, TestNode2, TestDiskID2)
	candidateReplica.Namespace = TestNamespace
	candidateReplica.Status.CurrentState = longhorn.InstanceStateRunning
	candidateReplica.Spec.HealthyAt = TestTimeNow
	engine.Status.ReplicaModeMap[candidateReplica.Name] = longhorn.ReplicaModeWO

	c.Assert(engineIndexer.Add(engine), IsNil)
	c.Assert(replicaIndexer.Add(sourceReplica), IsNil)
	c.Assert(replicaIndexer.Add(candidateReplica), IsNil)

	nodeID, err := imuc.selectTemporaryNode(TestNode1, TestVolumeName, nil)
	c.Assert(err, NotNil)
	c.Assert(nodeID, Equals, "")
}

func (s *TestSuite) TestProcessCurrentNodeSkipsRetryWhenSourceNodeIsDeleted(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateFailed)
	imu.Status.AbortRequested = true
	imu.Status.AbortReason = instanceManagerUpgradeAbortReasonSourceNodeDeleted
	imu.Status.ErrorMsg = "source node deleted"
	c.Assert(imuIndexer.Add(imu), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			CurrentNode: TestNode1,
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State:   longhorn.NodeUpgradeStateInProgress,
					IMUName: imu.Name,
				},
			},
		},
	}

	active, err := control.processCurrentNode(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, false)
	c.Assert(imuc.Status.CurrentNode, Equals, "")
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStateFailed)
	c.Assert(imuc.Status.Nodes[TestNode1].RetryCount, Equals, 0)
}

func (s *TestSuite) TestRetryFailedNodeResumesPersistedRelocationPlan(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-failed", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateFailed)
	imu.Status.StartedAt = TestTimeNow
	imu.Status.AbortRequested = true
	imu.Status.AbortReason = "timeout"
	imu.Status.ErrorMsg = "upgrade timed out"
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imuIndexer.Add(imu), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State:   longhorn.NodeUpgradeStateFailed,
					IMUName: imu.Name,
				},
			},
		},
	}

	active, err := control.retryFailedNode(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, true)
	c.Assert(imuc.Status.CurrentNode, Equals, TestNode1)
	info := imuc.Status.Nodes[TestNode1]
	c.Assert(info.State, Equals, longhorn.NodeUpgradeStateInProgress)
	c.Assert(info.IMUName, Equals, imu.Name)
	c.Assert(info.RetryCount, Equals, 1)

	updated, err := lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Get(context.TODO(), imu.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updated.Status.State, Equals, longhorn.InstanceManagerUpgradeStateRelocatingEngines)
	c.Assert(updated.Status.StartedAt, Not(Equals), TestTimeNow)
	c.Assert(updated.Status.AbortRequested, Equals, false)
	c.Assert(updated.Status.AbortReason, Equals, "")
	c.Assert(updated.Status.ErrorMsg, Equals, "")
	c.Assert(updated.Status.Engines, DeepEquals, imu.Status.Engines)
}

func (s *TestSuite) TestRetryFailedNodeWaitsForAffectedV2VolumeExpansion(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Status.State = longhorn.VolumeStateAttached
	volume.Status.ExpansionRequired = true
	c.Assert(volumeIndexer.Add(volume), IsNil)

	imu := newInstanceManagerUpgrade("imu-failed", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateFailed)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {OriginalNodeID: TestNode1, TemporaryNodeID: TestNode2},
	}
	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imuIndexer.Add(imu), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {State: longhorn.NodeUpgradeStateFailed, IMUName: imu.Name},
			},
		},
	}

	active, err := control.retryFailedNode(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, false)
	c.Assert(imuc.Status.CurrentNode, Equals, "")
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStateFailed)
	c.Assert(imuc.Status.Nodes[TestNode1].RetryCount, Equals, 0)

	updated, err := lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Get(context.TODO(), imu.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updated.Status.State, Equals, longhorn.InstanceManagerUpgradeStateFailed)

	completedExpansion := volume.DeepCopy()
	completedExpansion.Status.ExpansionRequired = false
	c.Assert(volumeIndexer.Update(completedExpansion), IsNil)
	control.enqueueIMUCForVolumeExpansionChange(volume, completedExpansion)
	c.Assert(control.queue.Len(), Equals, 1)

	active, err = control.retryFailedNode(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, true)
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStateInProgress)
}

func (s *TestSuite) TestPickNextPendingNodePreservesFailedNodeForRetry(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	activeIM := newInstanceManager("im-active", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil,
		longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	activePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, activeIM.Name, TestNamespace, TestNode1)
	c.Assert(imIndexer.Add(activeIM), IsNil)
	c.Assert(pIndexer.Add(activePod), IsNil)

	imu := newInstanceManagerUpgrade("imu-failed", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateFailed)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {OriginalNodeID: TestNode1, TemporaryNodeID: TestNode2},
	}
	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imuIndexer.Add(imu), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {State: longhorn.NodeUpgradeStateFailed, IMUName: imu.Name},
			},
		},
	}

	c.Assert(control.pickNextPendingNode(imuc), Equals, "")
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStateFailed)
	c.Assert(imuc.Status.Nodes[TestNode1].RetryCount, Equals, 0)

	active, err := control.retryFailedNode(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, true)
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStateInProgress)
	c.Assert(imuc.Status.Nodes[TestNode1].RetryCount, Equals, 1)
}

func (s *TestSuite) TestRetryFailedNodeSkipsDeletedSourceNode(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-source-deleted", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateFailed)
	imu.Status.AbortReason = instanceManagerUpgradeAbortReasonSourceNodeDeleted
	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imuIndexer.Add(imu), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State:   longhorn.NodeUpgradeStateFailed,
					IMUName: imu.Name,
				},
			},
		},
	}

	active, err := control.retryFailedNode(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, false)
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStateFailed)
	c.Assert(imuc.Status.Nodes[TestNode1].RetryCount, Equals, imucMaxNodeRetries)
}

func newUnsupportedInstanceManagerUpgrade(name, nodeID string) *longhorn.InstanceManagerUpgrade {
	imu := newInstanceManagerUpgrade(name, nodeID, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateFailed)
	imu.Status.AbortReason = instanceManagerUpgradeAbortReasonUnsupported
	imu.Status.ErrorMsg = "upgrade requirement unsupported: node " + nodeID + " has sharded volume " + TestVolumeName
	return imu
}

func (s *TestSuite) TestRetryFailedNodeRechecksUnsupportedWithoutChargingRetry(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newUnsupportedInstanceManagerUpgrade("imu-unsupported", TestNode1)
	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imuIndexer.Add(imu), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State:       longhorn.NodeUpgradeStateFailed,
					IMUName:     imu.Name,
					RetryCount:  imucMaxNodeRetries,
					CompletedAt: time.Now().Add(-2 * imucUnsupportedRecheckInterval).UTC().Format(time.RFC3339),
				},
			},
		},
	}
	queue := &delayRecordingQueue{
		TypedRateLimitingInterface: control.queue,
		delayed:                    map[any]time.Duration{},
	}
	control.queue = queue

	active, err := control.retryFailedNode(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, true)
	c.Assert(imuc.Status.CurrentNode, Equals, TestNode1)
	info := imuc.Status.Nodes[TestNode1]
	c.Assert(info.State, Equals, longhorn.NodeUpgradeStateInProgress)
	c.Assert(info.RetryCount, Equals, imucMaxNodeRetries)
	// A resumed node is requeued by syncIMUC, not by a scheduled re-check.
	c.Assert(queue.delayed, HasLen, 0)

	// The reason and message stay until reconcilePending runs the checks again,
	// so a lost control status write can still tell a re-check from a retry.
	updated, err := lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Get(context.TODO(), imu.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updated.Status.State, Equals, longhorn.InstanceManagerUpgradeStatePending)
	c.Assert(updated.Status.AbortReason, Equals, instanceManagerUpgradeAbortReasonUnsupported)
	c.Assert(updated.Status.ErrorMsg, Equals, imu.Status.ErrorMsg)
}

func (s *TestSuite) TestRetryFailedNodeDefersUnsupportedUntilRecheckInterval(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newUnsupportedInstanceManagerUpgrade("imu-unsupported", TestNode1)
	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imuIndexer.Add(imu), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		ObjectMeta: metav1.ObjectMeta{Name: types.InstanceManagerUpgradeControlName},
		Spec:       longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State:       longhorn.NodeUpgradeStateFailed,
					IMUName:     imu.Name,
					CompletedAt: util.Now(),
				},
			},
		},
	}
	queue := &delayRecordingQueue{
		TypedRateLimitingInterface: control.queue,
		delayed:                    map[any]time.Duration{},
	}
	control.queue = queue

	active, err := control.retryFailedNode(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, false)
	c.Assert(imuc.Status.CurrentNode, Equals, "")
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStateFailed)
	c.Assert(imuc.Status.Nodes[TestNode1].RetryCount, Equals, 0)
	// No event fires when the volume is removed, so the re-check must be scheduled.
	c.Assert(queue.delayed, HasLen, 1)
	delay := queue.delayed[TestNamespace+"/"+types.InstanceManagerUpgradeControlName]
	c.Assert(delay > 0 && delay <= imucUnsupportedRecheckInterval, Equals, true)

	updated, err := lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Get(context.TODO(), imu.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updated.Status.State, Equals, longhorn.InstanceManagerUpgradeStateFailed)
	c.Assert(updated.Status.AbortReason, Equals, instanceManagerUpgradeAbortReasonUnsupported)
}

// A previous reconcile resumed the IMU but lost the control status write, so the
// node still reads failed. The IMU's reason tells a re-check from a retry.
func (s *TestSuite) TestRetryFailedNodeAdoptsResumedIMUAfterLostStatusUpdate(c *C) {
	for _, tc := range []struct {
		name               string
		abortReason        string
		retryCount         int
		expectedRetryCount int
	}{
		{"re-check is not charged", instanceManagerUpgradeAbortReasonUnsupported, imucMaxNodeRetries, imucMaxNodeRetries},
		{"retry is charged once", "", imucMaxNodeRetries - 1, imucMaxNodeRetries},
	} {
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
		control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil, Commentf(tc.name))

		imu := newInstanceManagerUpgrade("imu-resumed", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStatePending)
		imu.Status.StartedAt = TestTimeNow
		imu.Status.AbortReason = tc.abortReason
		_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
		c.Assert(err, IsNil, Commentf(tc.name))
		c.Assert(imuIndexer.Add(imu), IsNil, Commentf(tc.name))

		imuc := &longhorn.InstanceManagerUpgradeControl{
			Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
			Status: longhorn.InstanceManagerUpgradeControlStatus{
				Nodes: map[string]longhorn.NodeUpgradeInfo{
					TestNode1: {
						State:       longhorn.NodeUpgradeStateFailed,
						IMUName:     imu.Name,
						RetryCount:  tc.retryCount,
						CompletedAt: util.Now(),
					},
				},
			},
		}

		active, err := control.retryFailedNode(imuc)
		c.Assert(err, IsNil, Commentf(tc.name))
		c.Assert(active, Equals, true, Commentf(tc.name))
		c.Assert(imuc.Status.CurrentNode, Equals, TestNode1, Commentf(tc.name))
		c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStateInProgress, Commentf(tc.name))
		c.Assert(imuc.Status.Nodes[TestNode1].RetryCount, Equals, tc.expectedRetryCount, Commentf(tc.name))

		// The IMU is adopted as is: no second resume, and its timeout window is kept.
		c.Assert(lhClient.Actions(), HasLen, 1, Commentf(tc.name))
		updated, err := lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Get(context.TODO(), imu.Name, metav1.GetOptions{})
		c.Assert(err, IsNil, Commentf(tc.name))
		c.Assert(updated.Status.State, Equals, longhorn.InstanceManagerUpgradeStatePending, Commentf(tc.name))
		c.Assert(updated.Status.StartedAt, Equals, TestTimeNow, Commentf(tc.name))
	}
}

func (s *TestSuite) TestRetryFailedNodeDoesNotBlockOtherNodesOnUnsupported(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	control, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	unsupportedIMU := newUnsupportedInstanceManagerUpgrade("imu-unsupported", TestNode1)
	timedOutIMU := newInstanceManagerUpgrade("imu-timeout", TestNode2, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateFailed)
	timedOutIMU.Status.AbortReason = "timeout"
	timedOutIMU.Status.ErrorMsg = "upgrade timed out"
	for _, imu := range []*longhorn.InstanceManagerUpgrade{unsupportedIMU, timedOutIMU} {
		_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(imuIndexer.Add(imu), IsNil)
	}

	imuc := &longhorn.InstanceManagerUpgradeControl{
		Spec: longhorn.InstanceManagerUpgradeControlSpec{TargetImage: TestExtraInstanceManagerImage},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State:       longhorn.NodeUpgradeStateFailed,
					IMUName:     unsupportedIMU.Name,
					CompletedAt: util.Now(),
				},
				TestNode2: {
					State:   longhorn.NodeUpgradeStateFailed,
					IMUName: timedOutIMU.Name,
				},
			},
		},
	}

	active, err := control.retryFailedNode(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, true)
	c.Assert(imuc.Status.CurrentNode, Equals, TestNode2)
	c.Assert(imuc.Status.Nodes[TestNode2].State, Equals, longhorn.NodeUpgradeStateInProgress)
	c.Assert(imuc.Status.Nodes[TestNode2].RetryCount, Equals, 1)
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStateFailed)
	c.Assert(imuc.Status.Nodes[TestNode1].RetryCount, Equals, 0)
}

func (s *TestSuite) TestEnsureSourceIMUpgradeTriggered(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateRelocatingEngines)
	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, TestNamespace, TestNode1)

	_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)
	_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = pIndexer.Add(pod)
	c.Assert(err, IsNil)

	err = imuc.ensureSourceIMUpgradeTriggered(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)

	updated, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updated.Spec.Image, Equals, TestExtraInstanceManagerImage)
}

func (s *TestSuite) TestEnsureSourceIMUpgradeDoesNotUpdateIMBeforePodLabelPatch(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateRelocatingEngines)
	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, TestNamespace, TestNode1)

	_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imIndexer.Add(im), IsNil)
	_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(pIndexer.Add(pod), IsNil)
	kubeClient.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, errors.New("pod label patch failed")
	})

	err = imuc.ensureSourceIMUpgradeTriggered(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, NotNil)

	updated, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updated.Spec.Image, Equals, TestInstanceManagerImage)
}

func (s *TestSuite) TestBuildPlannedDetachedReplicaPlan(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	engineIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
	replicaIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	volume := newVolume(TestVolumeName, 3)
	volume.Namespace = TestNamespace
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Status.State = longhorn.VolumeStateAttached
	volume.Status.CurrentImage = TestEngineImage
	volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	engine := newEngineForVolume(volume)
	engine.Spec.DataEngine = longhorn.DataEngineTypeV2
	engine.Spec.NodeID = TestNode2
	engine.Status.CurrentState = longhorn.InstanceStateRunning

	sourceReplica := newReplicaForVolume(volume, engine, TestNode1, TestDiskID1)
	sourceReplica.Namespace = TestNamespace
	sourceReplica.Status.CurrentState = longhorn.InstanceStateRunning
	otherReplica := newReplicaForVolume(volume, engine, TestNode2, TestDiskID2)
	otherReplica.Namespace = TestNamespace
	otherReplica.Status.CurrentState = longhorn.InstanceStateRunning

	unrelatedVolume := newVolume("unrelated-volume", 3)
	unrelatedVolume.Namespace = TestNamespace
	unrelatedVolume.Spec.DataEngine = longhorn.DataEngineTypeV2
	unrelatedVolume.Status.State = longhorn.VolumeStateAttached
	unrelatedVolume.Status.CurrentImage = TestEngineImage
	unrelatedEngine := newEngineForVolume(unrelatedVolume)
	unrelatedEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	unrelatedEngine.Spec.NodeID = TestNode2
	unrelatedEngine.Status.CurrentState = longhorn.InstanceStateError
	unrelatedReplica := newReplicaForVolume(unrelatedVolume, unrelatedEngine, TestNode2, TestDiskID2)
	unrelatedReplica.Namespace = TestNamespace
	unrelatedEngine.Spec.ReplicaAddressMap = map[string]string{
		unrelatedReplica.Name: "tcp://10.0.0.3:10000",
	}
	unrelatedEngine.Status.CurrentReplicaAddressMap = unrelatedEngine.Spec.ReplicaAddressMap

	engine.Spec.ReplicaAddressMap = map[string]string{
		sourceReplica.Name: "tcp://10.0.0.1:10000",
		otherReplica.Name:  "tcp://10.0.0.2:10000",
	}
	engine.Status.CurrentReplicaAddressMap = engine.Spec.ReplicaAddressMap
	engine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		sourceReplica.Name: longhorn.ReplicaModeRW,
		otherReplica.Name:  longhorn.ReplicaModeRW,
	}

	for _, obj := range []interface{}{volume, engine, sourceReplica, otherReplica, unrelatedVolume, unrelatedEngine, unrelatedReplica} {
		switch typed := obj.(type) {
		case *longhorn.Volume:
			err = volumeIndexer.Add(typed)
		case *longhorn.Engine:
			err = engineIndexer.Add(typed)
		case *longhorn.Replica:
			err = replicaIndexer.Add(typed)
		}
		c.Assert(err, IsNil)
	}

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStatePending)
	plan, err := imuc.buildPlannedDetachedReplicaPlan(imu)
	c.Assert(err, IsNil)
	c.Assert(plan, DeepEquals, map[string][]longhorn.PlannedDetachedReplica{
		TestVolumeName: {
			{
				Name:    sourceReplica.Name,
				Address: "10.0.0.1:10000",
			},
		},
	})

	volume.Status.Robustness = longhorn.VolumeRobustnessDegraded
	err = volumeIndexer.Update(volume)
	c.Assert(err, IsNil)
	_, err = imuc.buildPlannedDetachedReplicaPlan(imu)
	c.Assert(errors.Is(err, errUpgradePrecondition), Equals, true)
	volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	err = volumeIndexer.Update(volume)
	c.Assert(err, IsNil)

	imu.Status.PlannedDetachedReplicas = plan
	applied, err := imuc.arePlannedDetachedReplicasApplied(imu)
	c.Assert(err, IsNil)
	c.Assert(applied, Equals, false)

	delete(engine.Spec.ReplicaAddressMap, sourceReplica.Name)
	err = engineIndexer.Update(engine)
	c.Assert(err, IsNil)
	applied, err = imuc.arePlannedDetachedReplicasApplied(imu)
	c.Assert(err, IsNil)
	c.Assert(applied, Equals, false)

	delete(engine.Status.CurrentReplicaAddressMap, sourceReplica.Name)
	delete(engine.Status.ReplicaModeMap, sourceReplica.Name)
	engine.Status.ReplicaModeMap["10.0.0.1:10000"] = longhorn.ReplicaModeERR
	err = engineIndexer.Update(engine)
	c.Assert(err, IsNil)
	applied, err = imuc.arePlannedDetachedReplicasApplied(imu)
	c.Assert(err, IsNil)
	c.Assert(applied, Equals, false)

	delete(engine.Status.ReplicaModeMap, "10.0.0.1:10000")
	err = engineIndexer.Update(engine)
	c.Assert(err, IsNil)
	applied, err = imuc.arePlannedDetachedReplicasApplied(imu)
	c.Assert(err, IsNil)
	c.Assert(applied, Equals, true)
}

func (s *TestSuite) TestPendingWaitsForAffectedV2VolumeExpansion(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	efIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer()
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Status.ExpansionRequired = true
	volume.Status.State = longhorn.VolumeStateAttached
	volume.Status.CurrentNodeID = TestNode2
	volume.Status.CurrentEngineNodeID = TestNode2
	c.Assert(volumeIndexer.Add(volume), IsNil)

	// The volume status still points to the source node, but its migration EF
	// runs on the node about to be upgraded.
	frontend := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "migration-frontend",
			Namespace: TestNamespace,
			Labels:    map[string]string{types.LonghornLabelVolume: volume.Name},
		},
		Spec: longhorn.EngineFrontendSpec{InstanceSpec: longhorn.InstanceSpec{
			VolumeName: volume.Name,
			NodeID:     TestNode1,
			DataEngine: longhorn.DataEngineTypeV2,
		}},
	}
	c.Assert(efIndexer.Add(frontend), IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStatePending)
	expanding, err := imuc.hasPendingV2VolumeExpansion(imu)
	c.Assert(err, IsNil)
	c.Assert(expanding, Equals, true)

	frontend = frontend.DeepCopy()
	now := metav1.Now()
	frontend.DeletionTimestamp = &now
	c.Assert(efIndexer.Update(frontend), IsNil)
	expanding, err = imuc.hasPendingV2VolumeExpansion(imu)
	c.Assert(err, IsNil)
	c.Assert(expanding, Equals, false)

	volume = volume.DeepCopy()
	volume.Status.ExpansionRequired = false
	c.Assert(volumeIndexer.Update(volume), IsNil)
	expanding, err = imuc.hasPendingV2VolumeExpansion(imu)
	c.Assert(err, IsNil)
	c.Assert(expanding, Equals, false)

	volume.Status.ExpansionRequired = true
	volume.Status.State = longhorn.VolumeStateDetached
	volume.Spec.NodeID = TestNode1
	c.Assert(volumeIndexer.Update(volume), IsNil)
	expanding, err = imuc.hasPendingV2VolumeExpansion(imu)
	c.Assert(err, IsNil)
	c.Assert(expanding, Equals, true)
}

func (s *TestSuite) TestEngineFrontendChangeEnqueuesUninitializedOrPendingIMU(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	frontend := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{Name: "frontend", Namespace: TestNamespace},
		Spec:       longhorn.EngineFrontendSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode1}},
	}

	for _, state := range []longhorn.InstanceManagerUpgradeState{"", longhorn.InstanceManagerUpgradeStatePending} {
		imu := newInstanceManagerUpgrade("imu-"+string(state), TestNode1, TestExtraInstanceManagerImage, state)
		c.Assert(imuIndexer.Add(imu), IsNil)

		imuc.enqueueEngineFrontendChange(frontend)
		c.Assert(imuc.queue.Len(), Equals, 1)
		item, shutdown := imuc.queue.Get()
		c.Assert(shutdown, Equals, false)
		imuc.queue.Done(item)

		c.Assert(imuIndexer.Delete(imu), IsNil)
	}
}

func (s *TestSuite) TestPendingPersistsPlannedDetachedReplicasBeforeDetach(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	engineIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
	replicaIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	sourceIM := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	sourcePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, sourceIM.Name, TestNamespace, TestNode1)
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Status.State = longhorn.VolumeStateAttached
	volume.Status.CurrentImage = TestEngineImage
	volume.Status.CurrentEngineNodeID = TestNode2
	volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	engine := newEngineForVolume(volume)
	engine.Spec.DataEngine = longhorn.DataEngineTypeV2
	engine.Spec.NodeID = TestNode2
	engine.Status.CurrentState = longhorn.InstanceStateRunning

	sourceReplica := newReplicaForVolume(volume, engine, TestNode1, TestDiskID1)
	sourceReplica.Namespace = TestNamespace
	otherReplica := newReplicaForVolume(volume, engine, TestNode2, TestDiskID2)
	otherReplica.Namespace = TestNamespace
	engine.Spec.ReplicaAddressMap = map[string]string{
		sourceReplica.Name: "tcp://10.0.0.1:10000",
		otherReplica.Name:  "tcp://10.0.0.2:10000",
	}
	engine.Status.CurrentReplicaAddressMap = engine.Spec.ReplicaAddressMap
	engine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		sourceReplica.Name: longhorn.ReplicaModeRW,
		otherReplica.Name:  longhorn.ReplicaModeRW,
	}

	for _, obj := range []interface{}{sourceIM, volume, engine, sourceReplica, otherReplica} {
		switch typed := obj.(type) {
		case *longhorn.InstanceManager:
			err = imIndexer.Add(typed)
		case *longhorn.Volume:
			err = volumeIndexer.Add(typed)
		case *longhorn.Engine:
			err = engineIndexer.Add(typed)
		case *longhorn.Replica:
			err = replicaIndexer.Add(typed)
		}
		c.Assert(err, IsNil)
	}
	_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), sourcePod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = pIndexer.Add(sourcePod)
	c.Assert(err, IsNil)

	// A re-check arrives with the unsupported reason still set; passing checks clear it.
	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStatePending)
	imu.Status.AbortReason = instanceManagerUpgradeAbortReasonUnsupported
	imu.Status.ErrorMsg = "upgrade requirement unsupported: node " + TestNode1 + " has sharded volume " + TestVolumeName
	err = imuc.reconcilePending(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStatePending)
	c.Assert(imu.Status.AbortReason, Equals, "")
	c.Assert(imu.Status.ErrorMsg, Equals, "")
	c.Assert(imu.Status.PlannedDetachedReplicas[TestVolumeName], HasLen, 1)
	c.Assert(imu.Status.PlannedDetachedReplicas[TestVolumeName][0].Name, Equals, sourceReplica.Name)

	updatedEngine, err := imuc.ds.GetEngineRO(engine.Name)
	c.Assert(err, IsNil)
	c.Assert(updatedEngine.Spec.ReplicaAddressMap[sourceReplica.Name], Equals, "tcp://10.0.0.1:10000")
	updatedIM, err := imuc.ds.GetInstanceManagerRO(sourceIM.Name)
	c.Assert(err, IsNil)
	c.Assert(updatedIM.Spec.Image, Equals, TestInstanceManagerImage)
}

// Each case hits one of the three places in reconcilePending that turn
// errUpgradeUnsupported into a Failed IMU.
func (s *TestSuite) TestPendingMarksUnsupportedFailure(c *C) {
	newAttachedV2Volume := func(engineNodeID string) *longhorn.Volume {
		volume := newVolume(TestVolumeName, 1)
		volume.Namespace = TestNamespace
		volume.Spec.DataEngine = longhorn.DataEngineTypeV2
		volume.Spec.NodeID = engineNodeID
		volume.Status.State = longhorn.VolumeStateAttached
		volume.Status.CurrentImage = TestEngineImage
		volume.Status.CurrentNodeID = engineNodeID
		volume.Status.CurrentEngineNodeID = engineNodeID
		volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
		return volume
	}
	newRunningV2Engine := func(volume *longhorn.Volume, nodeID string) *longhorn.Engine {
		engine := newEngineForVolume(volume)
		engine.Labels[types.LonghornNodeKey] = nodeID
		engine.Spec.DataEngine = longhorn.DataEngineTypeV2
		engine.Spec.NodeID = nodeID
		engine.Status.CurrentState = longhorn.InstanceStateRunning
		return engine
	}

	for _, tc := range []struct {
		name     string
		setup    func(c *C, factories *util.InformerFactories)
		errorMsg string
	}{
		{
			name: "sharded volume with a shard on the node",
			setup: func(c *C, factories *util.InformerFactories) {
				volume := newAttachedV2Volume(TestNode2)
				volume.Spec.DataLayout.Type = longhorn.VolumeDataLayoutTypeSharded
				c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(volume), IsNil)
				shard := &longhorn.Shard{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "test-shard",
						Namespace: TestNamespace,
						Labels: map[string]string{
							types.LonghornNodeKey:     TestNode1,
							types.LonghornLabelVolume: volume.Name,
						},
					},
					Spec: longhorn.ShardSpec{NodeID: TestNode1},
				}
				c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Shards().Informer().GetIndexer().Add(shard), IsNil)
			},
			errorMsg: ".*has sharded volume.*",
		},
		{
			name: "engine on the node with no replica elsewhere",
			setup: func(c *C, factories *util.InformerFactories) {
				volume := newAttachedV2Volume(TestNode1)
				engine := newRunningV2Engine(volume, TestNode1)
				replica := newReplicaForVolume(volume, engine, TestNode1, TestDiskID1)
				replica.Namespace = TestNamespace
				c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(volume), IsNil)
				c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer().Add(engine), IsNil)
				c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer().Add(replica), IsNil)
			},
			errorMsg: ".*no replica exists on nodes other than source node.*",
		},
		{
			name: "replica on the node with no replica elsewhere",
			setup: func(c *C, factories *util.InformerFactories) {
				volume := newAttachedV2Volume(TestNode2)
				engine := newRunningV2Engine(volume, TestNode2)
				replica := newReplicaForVolume(volume, engine, TestNode1, TestDiskID1)
				replica.Namespace = TestNamespace
				engine.Spec.ReplicaAddressMap = map[string]string{replica.Name: "tcp://10.0.0.1:10000"}
				engine.Status.CurrentReplicaAddressMap = engine.Spec.ReplicaAddressMap
				engine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{replica.Name: longhorn.ReplicaModeRW}
				c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(volume), IsNil)
				c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer().Add(engine), IsNil)
				c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer().Add(replica), IsNil)
			},
			errorMsg: ".*has no replica outside upgrade node.*",
		},
	} {
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		factories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, factories, TestNode1)
		c.Assert(err, IsNil, Commentf(tc.name))

		sourceIM := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		sourcePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, sourceIM.Name, TestNamespace, TestNode1)
		c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer().Add(sourceIM), IsNil, Commentf(tc.name))
		c.Assert(factories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer().Add(sourcePod), IsNil, Commentf(tc.name))
		tc.setup(c, factories)

		imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStatePending)
		err = imuc.reconcilePending(imu, logrus.NewEntry(logrus.StandardLogger()))
		c.Assert(err, IsNil, Commentf(tc.name))
		c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateFailed, Commentf(tc.name))
		c.Assert(imu.Status.AbortReason, Equals, instanceManagerUpgradeAbortReasonUnsupported, Commentf(tc.name))
		c.Assert(imu.Status.AbortRequested, Equals, false, Commentf(tc.name))
		c.Assert(imu.Status.ErrorMsg, Matches, tc.errorMsg, Commentf(tc.name))
		c.Assert(imu.Status.Engines, HasLen, 0, Commentf(tc.name))
		c.Assert(imu.Status.PlannedDetachedReplicas, HasLen, 0, Commentf(tc.name))
	}
}

func (s *TestSuite) TestPendingResumesPersistedPlanAfterTargetImageConverges(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStatePending)
	imu.Status.PlannedDetachedReplicas = map[string][]longhorn.PlannedDetachedReplica{
		TestVolumeName: {{Name: "replica-on-source", Address: "10.0.0.1:10000"}},
	}
	im := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil,
		longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, TestNamespace, TestNode1)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "instance-manager", Image: TestExtraInstanceManagerImage, Ready: true}}

	c.Assert(imIndexer.Add(im), IsNil)
	c.Assert(pIndexer.Add(pod), IsNil)

	err = imuc.reconcilePending(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
}

func (s *TestSuite) TestWaitingForSourceIMWaitsForTargetPodSpecImage(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
	imu.Status.StartedAt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	sourceIM := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	tempIM := newInstanceManager("im-temp", longhorn.InstanceManagerStateRunning, TestNode2, TestNode2, TestIP2, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	sourcePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, sourceIM.Name, TestNamespace, TestNode1)
	sourcePod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestInstanceManagerImage}}
	sourcePod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "instance-manager", Image: TestInstanceManagerImage, Ready: true}}
	tempPod := newPod(&corev1.PodStatus{PodIP: TestIP2, Phase: corev1.PodRunning}, tempIM.Name, TestNamespace, TestNode2)
	tempPod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestInstanceManagerImage}}
	tempPod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "instance-manager", Image: TestInstanceManagerImage, Ready: true}}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.EngineNodeID = TestNode2
	volume.Status.CurrentEngineNodeID = TestNode2

	for _, im := range []*longhorn.InstanceManager{sourceIM, tempIM} {
		_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)
	}
	for _, pod := range []*corev1.Pod{sourcePod, tempPod} {
		_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = pIndexer.Add(pod)
		c.Assert(err, IsNil)
	}
	err = volumeIndexer.Add(volume)
	c.Assert(err, IsNil)

	err = imuc.reconcileWaitingForSourceIM(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
}

func (s *TestSuite) TestWaitingForSourceIMAdvancesWithResolvedContainerImage(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
	imu.Status.StartedAt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	sourceIM := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	tempIM := newInstanceManager("im-temp", longhorn.InstanceManagerStateRunning, TestNode2, TestNode2, TestIP2, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	sourcePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, sourceIM.Name, TestNamespace, TestNode1)
	sourcePod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestExtraInstanceManagerImage}}
	sourcePod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "instance-manager",
		Image: "example.com/instance-manager@sha256:resolved",
		Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Now())}},
	}}
	tempPod := newPod(&corev1.PodStatus{PodIP: TestIP2, Phase: corev1.PodRunning}, tempIM.Name, TestNamespace, TestNode2)
	tempPod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestInstanceManagerImage}}
	tempPod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "instance-manager", Image: TestInstanceManagerImage, Ready: true}}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.EngineNodeID = TestNode2
	volume.Status.CurrentEngineNodeID = TestNode2
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	node.Spec.Disks[TestDiskID2] = longhorn.DiskSpec{
		Type:            longhorn.DiskTypeBlock,
		Path:            "/dev/longhorn/test-block-disk",
		DiskDriver:      longhorn.DiskDriverAio,
		AllowScheduling: true,
	}
	node.Status.DiskStatus[TestDiskID2] = &longhorn.DiskStatus{
		Conditions: []longhorn.Condition{
			newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusTrue, ""),
			newNodeCondition(longhorn.DiskConditionTypeReady, longhorn.ConditionStatusTrue, ""),
		},
		Type:       longhorn.DiskTypeBlock,
		DiskDriver: longhorn.DiskDriverAio,
	}

	for _, im := range []*longhorn.InstanceManager{sourceIM, tempIM} {
		_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)
	}
	for _, pod := range []*corev1.Pod{sourcePod, tempPod} {
		_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = pIndexer.Add(pod)
		c.Assert(err, IsNil)
	}
	err = volumeIndexer.Add(volume)
	c.Assert(err, IsNil)
	_, err = lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = nodeIndexer.Add(node)
	c.Assert(err, IsNil)

	err = imuc.reconcileWaitingForSourceIM(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateRestoringEngines)
}

func (s *TestSuite) TestSourceIMReadyForRestoreAllowsNoBlockDisk(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	im := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil,
		longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, TestNamespace, TestNode1)
	pod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestExtraInstanceManagerImage}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "instance-manager",
		Image: "example.com/instance-manager@sha256:resolved",
		Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")

	c.Assert(imIndexer.Add(im), IsNil)
	c.Assert(pIndexer.Add(pod), IsNil)
	c.Assert(nodeIndexer.Add(node), IsNil)

	ready, err := imuc.isSourceIMReadyForRestore(TestNode1)
	c.Assert(err, IsNil)
	c.Assert(ready, Equals, true)
}

func (s *TestSuite) TestWaitingForSourceIMWaitsWhenSourceIMIsNotReadyForEngineRestore(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
	imu.Status.StartedAt = time.Now().Add(-time.Minute).UTC().Format(time.RFC3339)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	sourceIM := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	tempIM := newInstanceManager("im-temp", longhorn.InstanceManagerStateRunning, TestNode2, TestNode2, TestIP2, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	sourcePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, sourceIM.Name, TestNamespace, TestNode1)
	sourcePod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestExtraInstanceManagerImage}}
	sourcePod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "instance-manager",
		Image: TestExtraInstanceManagerImage,
		Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Now())}},
	}}
	tempPod := newPod(&corev1.PodStatus{PodIP: TestIP2, Phase: corev1.PodRunning}, tempIM.Name, TestNamespace, TestNode2)
	tempPod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestInstanceManagerImage}}
	tempPod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "instance-manager", Image: TestInstanceManagerImage, Ready: true}}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.EngineNodeID = TestNode2
	volume.Status.CurrentEngineNodeID = TestNode2
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	node.Spec.Disks[TestDiskID2] = longhorn.DiskSpec{
		Type:            longhorn.DiskTypeBlock,
		Path:            "/dev/longhorn/test-block-disk",
		DiskDriver:      longhorn.DiskDriverAio,
		AllowScheduling: true,
	}
	node.Status.DiskStatus[TestDiskID2] = &longhorn.DiskStatus{
		Conditions: []longhorn.Condition{
			newNodeCondition(longhorn.DiskConditionTypeSchedulable, longhorn.ConditionStatusFalse, ""),
			newNodeCondition(longhorn.DiskConditionTypeReady, longhorn.ConditionStatusTrue, ""),
		},
		Type:       longhorn.DiskTypeBlock,
		DiskDriver: longhorn.DiskDriverAio,
	}

	for _, im := range []*longhorn.InstanceManager{sourceIM, tempIM} {
		_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)
	}
	for _, pod := range []*corev1.Pod{sourcePod, tempPod} {
		_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = pIndexer.Add(pod)
		c.Assert(err, IsNil)
	}
	err = volumeIndexer.Add(volume)
	c.Assert(err, IsNil)
	_, err = lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = nodeIndexer.Add(node)
	c.Assert(err, IsNil)

	err = imuc.reconcileWaitingForSourceIM(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
}

func (s *TestSuite) TestWaitingForHealthyVolumesWaitsForOriginalNodeHealthBeforeComplete(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.NodeID = TestNode1
	volume.Status.CurrentEngineNodeID = TestNode1
	volume.Status.Robustness = longhorn.VolumeRobustnessDegraded

	err = volumeIndexer.Add(volume)
	c.Assert(err, IsNil)

	err = imuc.reconcileWaitingForHealthyVolumes(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes)
}

func (s *TestSuite) TestWaitingForHealthyVolumesCompletesAfterOriginalNodeHealthy(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.NodeID = TestNode1
	volume.Status.CurrentEngineNodeID = TestNode1
	volume.Status.Robustness = longhorn.VolumeRobustnessHealthy

	err = volumeIndexer.Add(volume)
	c.Assert(err, IsNil)

	err = imuc.reconcileWaitingForHealthyVolumes(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateCompleted)
}

func (s *TestSuite) TestWaitingForHealthyVolumesCompletesWhenVolumeIsDetached(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	imu.Status.PlannedDetachedReplicas = map[string][]longhorn.PlannedDetachedReplica{
		TestVolumeName: {{Name: TestReplicaName}},
	}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Status.State = longhorn.VolumeStateDetached

	err = volumeIndexer.Add(volume)
	c.Assert(err, IsNil)

	err = imuc.reconcileWaitingForHealthyVolumes(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateCompleted)
	c.Assert(imu.Status.Engines, HasLen, 0)
	c.Assert(imu.Status.PlannedDetachedReplicas, HasLen, 0)
}

func (s *TestSuite) TestRestoringEnginesWaitsForOriginalNodeSwitchover(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)
	c.Assert(nodeIndexer.Add(newNode(TestNode1, TestNamespace, false, longhorn.ConditionStatusTrue, "")), IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateRestoringEngines)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.NodeID = TestNode1
	volume.Spec.EngineNodeID = TestNode2
	volume.Status.CurrentEngineNodeID = TestNode2
	volume.Status.Robustness = longhorn.VolumeRobustnessDegraded

	_, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = volumeIndexer.Add(volume)
	c.Assert(err, IsNil)

	err = imuc.reconcileRestoringEngines(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateRestoringEngines)

	updated, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), TestVolumeName, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updated.Spec.EngineNodeID, Equals, TestNode2)
}

func (s *TestSuite) TestRestoringEnginesDoesNotCompleteWithPendingTemporarySwitchover(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)
	c.Assert(nodeIndexer.Add(newNode(TestNode1, TestNamespace, false, longhorn.ConditionStatusTrue, "")), IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateRestoringEngines)
	imu.Status.AbortRequested = true
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.NodeID = TestNode1
	volume.Spec.EngineNodeID = TestNode2
	volume.Status.CurrentEngineNodeID = TestNode1
	c.Assert(volumeIndexer.Add(volume), IsNil)

	err = imuc.reconcileRestoringEngines(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateRestoringEngines)
	c.Assert(imu.Status.Engines, HasLen, 1)
}

func (s *TestSuite) TestRestoringEnginesFailsWhenSourceNodeIsDeleted(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	node := newNode(TestNode1, TestNamespace, false, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonKubernetesNodeGone))
	c.Assert(nodeIndexer.Add(node), IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateRestoringEngines)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	imu.Status.PlannedDetachedReplicas = map[string][]longhorn.PlannedDetachedReplica{
		TestVolumeName: {{Name: "replica-on-source"}},
	}

	err = imuc.reconcileRestoringEngines(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateFailed)
	c.Assert(imu.Status.AbortReason, Equals, instanceManagerUpgradeAbortReasonSourceNodeDeleted)
	c.Assert(imu.Status.Engines, IsNil)
	c.Assert(imu.Status.PlannedDetachedReplicas, IsNil)
}

func (s *TestSuite) TestRestoringEnginesWaitsForHealthyVolumesAfterOriginalNodeSwitchover(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)
	c.Assert(nodeIndexer.Add(newNode(TestNode1, TestNamespace, false, longhorn.ConditionStatusTrue, "")), IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateRestoringEngines)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.NodeID = TestNode1
	volume.Status.CurrentEngineNodeID = TestNode1
	volume.Status.Robustness = longhorn.VolumeRobustnessDegraded

	err = volumeIndexer.Add(volume)
	c.Assert(err, IsNil)

	err = imuc.reconcileRestoringEngines(imu, logrus.NewEntry(logrus.StandardLogger()))
	c.Assert(err, IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes)
}

// The recorded spec.engineNodeID is written back, and the source IM is not
// needed when it resolves to another node.
func (s *TestSuite) TestRestoringEnginesRestoresOriginalEngineNodeID(c *C) {
	for name, tc := range map[string]struct {
		nodeID               string
		originalEngineNodeID string
		restoredNodeID       string
	}{
		"empty value follows the volume reattached to the temporary node": {TestNode2, "", TestNode2},
		"explicit value is kept":              {TestNode2, "test-node-name-3", "test-node-name-3"},
		"detached volume with explicit value": {"", "test-node-name-3", ""},
	} {
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
		volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
		imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)
		// The source node has no instance manager, so the source IM is not ready.
		c.Assert(nodeIndexer.Add(newNode(TestNode1, TestNamespace, false, longhorn.ConditionStatusTrue, "")), IsNil)

		imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateRestoringEngines)
		imu.Status.Engines = map[string]longhorn.EngineRelocation{
			TestVolumeName: {
				OriginalNodeID:       TestNode1,
				OriginalEngineNodeID: tc.originalEngineNodeID,
				TemporaryNodeID:      TestNode2,
			},
		}
		volume := newVolume(TestVolumeName, 2)
		volume.Namespace = TestNamespace
		volume.Spec.NodeID = tc.nodeID
		volume.Spec.EngineNodeID = TestNode2
		volume.Status.CurrentNodeID = volume.Spec.NodeID
		volume.Status.CurrentEngineNodeID = TestNode2
		_, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(volumeIndexer.Add(volume), IsNil)

		c.Assert(imuc.reconcileRestoringEngines(imu, logrus.NewEntry(logrus.StandardLogger())), IsNil)
		updated, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), TestVolumeName, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(updated.Spec.EngineNodeID, Equals, tc.originalEngineNodeID, Commentf("%s", name))

		// The restoration completes once the engine runs on the resolved node.
		updated.Status.CurrentEngineNodeID = tc.restoredNodeID
		c.Assert(volumeIndexer.Update(updated), IsNil)
		c.Assert(imuc.reconcileRestoringEngines(imu, logrus.NewEntry(logrus.StandardLogger())), IsNil)
		c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes, Commentf("%s", name))
	}
}

func (s *TestSuite) TestRestoreKeepsEngineOffInitiatorOnlyAttachNode(c *C) {
	const initiatorOnlyNode = "test-node-name-3"
	for name, tc := range map[string]struct {
		nodeID   string
		original string
		// fullIM is an initiator-only node whose instance manager is still in full mode.
		fullIM   bool
		expected string
	}{
		"empty value would place the engine on the initiator-only node": {initiatorOnlyNode, "", false, TestNode2},
		"same while its instance manager is still full":                 {initiatorOnlyNode, "", true, TestNode2},
		"recorded node can run the engine":                              {initiatorOnlyNode, "test-node-name-4", false, "test-node-name-4"},
		"detached volume takes the recorded value":                      {"", "", false, ""},
	} {
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()
		imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)
		c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(newNode(TestNode1, TestNamespace, false, longhorn.ConditionStatusTrue, "")), IsNil)
		im := newInstanceManager("im-initiator-only", longhorn.InstanceManagerStateRunning, initiatorOnlyNode, initiatorOnlyNode, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		im.Status.DataEngineStatus.V2.InitiatorOnly = !tc.fullIM
		c.Assert(lhInformers.InstanceManagers().Informer().GetIndexer().Add(im), IsNil)

		kubeNode := newKubernetesNode(initiatorOnlyNode, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Labels = map[string]string{types.NodeV2DataEngineInitiatorOnlyLabelKey: types.NodeV2DataEngineInitiatorOnlyLabelTrue}
		c.Assert(informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer().Add(kubeNode), IsNil)

		reloc := longhorn.EngineRelocation{OriginalNodeID: TestNode1, OriginalEngineNodeID: tc.original, TemporaryNodeID: TestNode2}
		newVol := func() *longhorn.Volume {
			volume := newVolume(TestVolumeName, 2)
			volume.Namespace = TestNamespace
			volume.Spec.NodeID = tc.nodeID
			volume.Spec.EngineNodeID = TestNode2
			if tc.nodeID != "" {
				volume.Status.CurrentNodeID = tc.nodeID
				volume.Status.CurrentEngineNodeID = TestNode2
			}
			return volume
		}
		volume, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), newVol(), metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(lhInformers.Volumes().Informer().GetIndexer().Add(volume), IsNil)

		imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateRestoringEngines)
		imu.Status.Engines = map[string]longhorn.EngineRelocation{TestVolumeName: reloc}
		c.Assert(imuc.reconcileRestoringEngines(imu, logrus.NewEntry(logrus.StandardLogger())), IsNil)
		updated, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), TestVolumeName, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(updated.Spec.EngineNodeID, Equals, tc.expected, Commentf("%s", name))
		if tc.expected == TestNode2 {
			c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes, Commentf("%s", name))
		}

		// The temporary node has no instance manager and no replica node can replace it.
		_, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Update(context.TODO(), newVol(), metav1.UpdateOptions{})
		c.Assert(err, IsNil)
		abort, newTempNode, err := imuc.handleTemporaryNodeFailureForVolume(imu, TestVolumeName, reloc, newVol(), logrus.NewEntry(logrus.StandardLogger()))
		c.Assert(err, IsNil)
		c.Assert(abort, Equals, true, Commentf("%s", name))
		c.Assert(newTempNode, Equals, "")
		updated, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), TestVolumeName, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(updated.Spec.EngineNodeID, Equals, tc.expected, Commentf("%s", name))
	}
}

func (s *TestSuite) TestLiveUpgradeLeavesAttachingVolume(c *C) {
	const attachNode = "test-node-name-3"
	for state, engineNodeID := range map[longhorn.InstanceManagerUpgradeState]string{
		longhorn.InstanceManagerUpgradeStateRelocatingEngines:  "",
		longhorn.InstanceManagerUpgradeStateWaitingForSourceIM: TestNode2,
		longhorn.InstanceManagerUpgradeStateRestoringEngines:   TestNode2,
	} {
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()
		imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)
		c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(newNode(TestNode1, TestNamespace, false, longhorn.ConditionStatusTrue, "")), IsNil)

		sourceIM := newInstanceManager("im-source", longhorn.InstanceManagerStateStarting, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		c.Assert(lhInformers.InstanceManagers().Informer().GetIndexer().Add(sourceIM), IsNil)
		sourcePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, sourceIM.Name, TestNamespace, TestNode1)
		c.Assert(informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer().Add(sourcePod), IsNil)

		volume := newVolume(TestVolumeName, 2)
		volume.Namespace = TestNamespace
		volume.Spec.NodeID = attachNode
		volume.Spec.EngineNodeID = engineNodeID
		volume.Status.State = longhorn.VolumeStateAttaching
		volume, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(lhInformers.Volumes().Informer().GetIndexer().Add(volume), IsNil)

		imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, state)
		imu.Status.Engines = map[string]longhorn.EngineRelocation{TestVolumeName: {OriginalNodeID: TestNode1, TemporaryNodeID: TestNode2}}
		log := logrus.NewEntry(logrus.StandardLogger())
		switch state {
		case longhorn.InstanceManagerUpgradeStateRelocatingEngines:
			err = imuc.reconcileRelocatingEngines(imu, log)
		case longhorn.InstanceManagerUpgradeStateWaitingForSourceIM:
			err = imuc.reconcileWaitingForSourceIM(imu, log)
		default:
			err = imuc.reconcileRestoringEngines(imu, log)
		}
		c.Assert(err, IsNil, Commentf("%s", state))
		c.Assert(imu.Status.State, Equals, state)
		updated, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), TestVolumeName, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(updated.Spec.EngineNodeID, Equals, engineNodeID, Commentf("%s", state))
	}
}

// A volume detached during relocation has no engine to move: once it is
// directed to the temporary node, the relocation does not wait for it.
func (s *TestSuite) TestRelocatingEnginesDoesNotWaitForDetachedVolume(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)
	// The source IM already runs the target image, so no in-place upgrade is triggered.
	im := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	c.Assert(imIndexer.Add(im), IsNil)
	pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
	c.Assert(informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer().Add(pod), IsNil)

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateRelocatingEngines)
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	volume := newVolume(TestVolumeName, 2)
	volume.Namespace = TestNamespace
	volume.Spec.NodeID = ""
	volume.Spec.EngineNodeID = TestNode2
	volume.Status.CurrentEngineNodeID = ""
	c.Assert(volumeIndexer.Add(volume), IsNil)

	c.Assert(imuc.reconcileRelocatingEngines(imu, logrus.NewEntry(logrus.StandardLogger())), IsNil)
	c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
}

func (s *TestSuite) TestSyncInPlaceUpgradedInstanceManagerPod(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
	pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
	pod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestInstanceManagerImage}}

	for _, obj := range []cache.Indexer{imIndexer, imuIndexer, pIndexer} {
		_ = obj
	}

	_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imuIndexer.Add(imu)
	c.Assert(err, IsNil)

	_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = pIndexer.Add(pod)
	c.Assert(err, IsNil)

	handled, err := imc.syncInPlaceUpgradedInstanceManagerPod(im, imu)
	c.Assert(err, IsNil)
	c.Assert(handled, Equals, true)

	updatedPod, err := kubeClient.CoreV1().Pods(TestNamespace).Get(context.TODO(), pod.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updatedPod.Spec.Containers[0].Image, Equals, TestExtraInstanceManagerImage)
}

func (s *TestSuite) TestSyncInPlaceUpgradedInstanceManagerPodDoesNotBlockRecreateWhenPodMissing(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()

	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)

	_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imuIndexer.Add(imu)
	c.Assert(err, IsNil)

	handled, err := imc.syncInPlaceUpgradedInstanceManagerPod(im, imu)
	c.Assert(err, IsNil)
	c.Assert(handled, Equals, false)
}

func (s *TestSuite) TestSyncStatusWithPodSetsUpgradingDuringLiveUpgrade(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
	pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
	pod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: TestExtraInstanceManagerImage}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "instance-manager", Ready: false}}

	_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imuIndexer.Add(imu)
	c.Assert(err, IsNil)

	_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = pIndexer.Add(pod)
	c.Assert(err, IsNil)

	err = imc.syncStatusWithPod(im)
	c.Assert(err, IsNil)
	c.Assert(im.Status.CurrentState, Equals, longhorn.InstanceManagerStateUpgrading)
	c.Assert(types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady).Reason, Equals, longhorn.InstanceManagerConditionReasonPodUpgrading)
}

func (s *TestSuite) TestSyncInstanceStatusPreservesEngineFrontendsDuringLiveUpgrade(c *C) {
	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateUpgrading, TestNode1, TestNode1, TestIP1,
		map[string]longhorn.InstanceProcess{TestEngineName: {}},
		map[string]longhorn.InstanceProcess{TestVolumeName: {}},
		map[string]longhorn.InstanceProcess{TestReplicaName: {}},
		longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	imc := &InstanceManagerController{}

	err := imc.syncInstanceStatus(im)
	c.Assert(err, IsNil)
	c.Assert(im.Status.InstanceEngines, IsNil)
	c.Assert(im.Status.InstanceReplicas, IsNil)
	c.Assert(im.Status.InstanceEngineFrontends, HasLen, 1)
}

func (s *TestSuite) TestSyncStatusWithPodSetsUpgradingWhenPodMissingDuringLiveUpgrade(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()

	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)

	_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imuIndexer.Add(imu)
	c.Assert(err, IsNil)

	err = imc.syncStatusWithPod(im)
	c.Assert(err, IsNil)
	c.Assert(im.Status.CurrentState, Equals, longhorn.InstanceManagerStateUpgrading)
	c.Assert(types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady).Reason, Equals, longhorn.InstanceManagerConditionReasonPodUpgrading)
}

func (s *TestSuite) TestHandlePodRecreatesMissingPodDuringLiveUpgrade(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	lhNodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	kubeNodeIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	createDangerZoneSettingsForV2(c, lhClient, sIndexer)

	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	_, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = kubeNodeIndexer.Add(kubeNode)
	c.Assert(err, IsNil)

	lhNode := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	_, err = lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), lhNode, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = lhNodeIndexer.Add(lhNode)
	c.Assert(err, IsNil)

	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateUpgrading, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)

	_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imuIndexer.Add(imu)
	c.Assert(err, IsNil)

	err = imc.handlePod(im)
	c.Assert(err, IsNil)

	pod, err := kubeClient.CoreV1().Pods(TestNamespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(pod.Spec.Containers[0].Name, Equals, "instance-manager")
}

type fakeInstanceServiceLogServer struct {
	imrpc.UnimplementedInstanceServiceServer
	healthpb.UnimplementedHealthServer

	lock   sync.Mutex
	levels []string
	flags  []string
}

func (f *fakeInstanceServiceLogServer) Check(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
}

func (f *fakeInstanceServiceLogServer) VersionGet(context.Context, *emptypb.Empty) (*imrpc.VersionResponse, error) {
	return &imrpc.VersionResponse{
		InstanceManagerAPIMinVersion: engineapi.MinInstanceManagerAPIVersion,
		InstanceManagerAPIVersion:    engineapi.CurrentInstanceManagerAPIVersion,
	}, nil
}

func (f *fakeInstanceServiceLogServer) LogSetLevel(_ context.Context, req *imrpc.LogSetLevelRequest) (*emptypb.Empty, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.levels = append(f.levels, req.DataEngine.String()+"/"+req.Level)
	return &emptypb.Empty{}, nil
}

func (f *fakeInstanceServiceLogServer) LogSetFlags(_ context.Context, req *imrpc.LogSetFlagsRequest) (*emptypb.Empty, error) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.flags = append(f.flags, req.DataEngine.String()+"/"+req.Flags)
	return &emptypb.Empty{}, nil
}

func (s *TestSuite) TestHandlePodSyncsLogSettingsDuringLiveUpgrade(c *C) {
	// The instance manager client dials the fixed instance service port, so serve a fake one on loopback.
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", engineapi.InstanceManagerInstanceServiceDefaultPort))
	if err != nil {
		c.Skip(fmt.Sprintf("instance service port is unavailable: %v", err))
	}
	server := grpc.NewServer()
	logServer := &fakeInstanceServiceLogServer{}
	imrpc.RegisterInstanceServiceServer(server, logServer)
	healthpb.RegisterHealthServer(server, logServer)
	go func() {
		_ = server.Serve(listener)
	}()
	defer server.Stop()

	for _, state := range []longhorn.InstanceManagerUpgradeState{
		longhorn.InstanceManagerUpgradeStatePending,
		longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes,
	} {
		logServer.lock.Lock()
		logServer.levels, logServer.flags = nil, nil
		logServer.lock.Unlock()

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

		imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
		c.Assert(err, IsNil)

		for name, value := range map[types.SettingName]string{
			types.SettingNameLogLevel:           "Info",
			types.SettingNameDataEngineLogLevel: `{"v2":"Notice"}`,
			types.SettingNameDataEngineLogFlags: `{"v2":""}`,
		} {
			setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), newSetting(string(name), value), metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Add(setting)
			c.Assert(err, IsNil)
		}

		im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, "127.0.0.1", nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
		im.Status.APIMinVersion = engineapi.MinInstanceManagerAPIVersion
		im.Status.APIVersion = engineapi.CurrentInstanceManagerAPIVersion
		imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, state)
		pod := newPod(&corev1.PodStatus{PodIP: "127.0.0.1", Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)

		_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = imIndexer.Add(im)
		c.Assert(err, IsNil)

		_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = imuIndexer.Add(imu)
		c.Assert(err, IsNil)

		_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = pIndexer.Add(pod)
		c.Assert(err, IsNil)

		err = imc.handlePod(im)
		c.Assert(err, IsNil)

		logServer.lock.Lock()
		levels, flags := logServer.levels, logServer.flags
		logServer.lock.Unlock()
		c.Assert(levels, DeepEquals, []string{"DATA_ENGINE_V1/Info", "DATA_ENGINE_V2/Notice"}, Commentf("upgrade state %v", state))
		c.Assert(flags, DeepEquals, []string{"DATA_ENGINE_V2/"}, Commentf("upgrade state %v", state))

		_, err = kubeClient.CoreV1().Pods(TestNamespace).Get(context.TODO(), im.Name, metav1.GetOptions{})
		c.Assert(err, IsNil, Commentf("upgrade state %v: pod should be kept during upgrade", state))
	}
}

func (s *TestSuite) TestSyncStatusWithPodSetsUpgradingWhenPodDeletingDuringLiveUpgrade(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
	pod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, im.Name, im.Namespace, im.Spec.NodeID)
	now := metav1.Now()
	pod.DeletionTimestamp = &now

	_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imuIndexer.Add(imu)
	c.Assert(err, IsNil)

	_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = pIndexer.Add(pod)
	c.Assert(err, IsNil)

	err = imc.syncStatusWithPod(im)
	c.Assert(err, IsNil)
	c.Assert(im.Status.CurrentState, Equals, longhorn.InstanceManagerStateUpgrading)
	c.Assert(types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady).Reason, Equals, longhorn.InstanceManagerConditionReasonPodUpgrading)
}

func (s *TestSuite) TestSyncStatusWithPodSetsUpgradingWhenPodFailedDuringLiveUpgrade(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
	pod := newPod(&corev1.PodStatus{Phase: corev1.PodFailed}, im.Name, im.Namespace, im.Spec.NodeID)

	_, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	_, err = lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).Create(context.TODO(), imu, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imuIndexer.Add(imu)
	c.Assert(err, IsNil)

	_, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), pod, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = pIndexer.Add(pod)
	c.Assert(err, IsNil)

	err = imc.syncStatusWithPod(im)
	c.Assert(err, IsNil)
	c.Assert(im.Status.CurrentState, Equals, longhorn.InstanceManagerStateUpgrading)
	c.Assert(types.GetCondition(im.Status.Conditions, longhorn.InstanceManagerConditionTypePodReady).Reason, Equals, longhorn.InstanceManagerConditionReasonPodUpgrading)
}

func (s *TestSuite) TestAreDangerZoneSettingsSyncedToIMPodShortCircuitsForUpgrading(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	im := newInstanceManager("im-upgrade", longhorn.InstanceManagerStateUpgrading, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	isSynced, unsynced, isPodDeletedOrNotRunning, areInstancesRunningInPod, err := imc.areDangerZoneSettingsSyncedToIMPod(im)
	c.Assert(err, IsNil)
	c.Assert(isSynced, Equals, true)
	c.Assert(len(unsynced), Equals, 0)
	c.Assert(isPodDeletedOrNotRunning, Equals, true)
	c.Assert(areInstancesRunningInPod, Equals, false)
}

func (s *TestSuite) TestSyncInstanceManagerUpgradeSkipsIMUCCreationWhenAutomaticUpgradeDisabled(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

	imc, err := newTestInstanceManagerController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	for _, setting := range []*longhorn.Setting{
		newDefaultInstanceManagerImageSetting(),
		newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"false"}`),
	} {
		created, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(sIndexer.Add(created), IsNil)
	}

	im := newInstanceManager("im-old-v2", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)

	err = imc.syncInstanceManagerUpgrade(im)
	c.Assert(err, IsNil)

	imucs, err := lhClient.LonghornV1beta2().InstanceManagerUpgradeControls(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(imucs.Items, HasLen, 0)
}

func (s *TestSuite) TestInstanceManagerUpgradeControlDoesNotStartNextNodeWhenAutomaticUpgradeDisabled(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

	imucController, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	setting := newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"false"}`)
	createdSetting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(sIndexer.Add(createdSetting), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		ObjectMeta: metav1.ObjectMeta{
			Name:      types.InstanceManagerUpgradeControlName,
			Namespace: TestNamespace,
		},
		Spec: longhorn.InstanceManagerUpgradeControlSpec{
			TargetImage: TestInstanceManagerImage,
		},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State: longhorn.NodeUpgradeStatePending,
				},
			},
		},
	}

	active, err := imucController.reconcile(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, false)
	c.Assert(imuc.Status.CurrentNode, Equals, "")
	c.Assert(imuc.Status.Nodes[TestNode1].State, Equals, longhorn.NodeUpgradeStatePending)

	imus, err := lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(imus.Items, HasLen, 0)
}

func (s *TestSuite) TestInstanceManagerUpgradeControlRespectsScheduledNewTargetCycle(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	imucController, err := newTestInstanceManagerUpgradeControlController(lhClient, kubeClient, extensionsClient, informerFactories, TestNode1)
	c.Assert(err, IsNil)

	setting := newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade), `{"v2":"true"}`)
	c.Assert(sIndexer.Add(setting), IsNil)
	activeIM := newInstanceManager("im-old", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil,
		longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	activePod := newPod(&corev1.PodStatus{PodIP: TestIP1, Phase: corev1.PodRunning}, activeIM.Name, TestNamespace, TestNode1)
	c.Assert(imIndexer.Add(activeIM), IsNil)
	c.Assert(pIndexer.Add(activePod), IsNil)

	imuc := &longhorn.InstanceManagerUpgradeControl{
		ObjectMeta: metav1.ObjectMeta{Name: types.InstanceManagerUpgradeControlName, Namespace: TestNamespace},
		Spec: longhorn.InstanceManagerUpgradeControlSpec{
			TargetImage: TestExtraInstanceManagerImage,
			StartAt:     time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
		},
		Status: longhorn.InstanceManagerUpgradeControlStatus{
			Nodes: map[string]longhorn.NodeUpgradeInfo{
				TestNode1: {
					State:     longhorn.NodeUpgradeStateCompleted,
					StartedAt: util.Now(),
				},
			},
		},
	}

	active, err := imucController.reconcile(imuc)
	c.Assert(err, IsNil)
	c.Assert(active, Equals, false)
	info := imuc.Status.Nodes[TestNode1]
	c.Assert(info.State, Equals, longhorn.NodeUpgradeStatePending)
	c.Assert(info.StartedAt, Equals, "")

	imus, err := lhClient.LonghornV1beta2().InstanceManagerUpgrades(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(imus.Items, HasLen, 0)
}

// An empty upgrade plan is intentional for DR volumes. Recovery must still
// gate completion, including when only a replica resides on the upgraded node.
func (s *TestSuite) TestDRVolumeRecoveryGatesUpgradeCompletion(c *C) {
	cases := []struct {
		name     string
		change   func(*longhorn.Volume, *longhorn.Engine, *longhorn.Replica)
		complete bool
	}{
		{"DR-only engine node recovered", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) { r.Spec.NodeID = TestNode2 }, true},
		{"replica-only node recovered", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			v.Status.CurrentNodeID = TestNode2
			v.Status.CurrentEngineNodeID = TestNode2
			e.Spec.NodeID = TestNode2
		}, true},
		{"detached DR with failed local replica", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			v.Status.State = longhorn.VolumeStateDetached
			v.Status.CurrentNodeID = ""
			v.Status.CurrentEngineNodeID = ""
			e.Spec.NodeID = ""
			r.Status.CurrentState = longhorn.InstanceStateStopped
			r.Spec.FailedAt = util.Now()
		}, false},
		{"DR-only engine node degraded", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			r.Spec.NodeID = TestNode2
			v.Status.Robustness = longhorn.VolumeRobustnessDegraded
		}, false},
		{"replica-only node rebuilding", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			v.Status.CurrentNodeID = TestNode2
			v.Status.CurrentEngineNodeID = TestNode2
			e.Spec.NodeID = TestNode2
			e.Status.ReplicaModeMap[r.Name] = longhorn.ReplicaModeWO
		}, false},
		{"replica address changed after restart", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) { r.Status.Port++ }, false},
		{"degraded", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			v.Status.Robustness = longhorn.VolumeRobustnessDegraded
		}, false},
		{"engine stopped", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			e.Status.CurrentState = longhorn.InstanceStateStopped
		}, false},
		{"replica stopped despite stale healthy status", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			r.Status.CurrentState = longhorn.InstanceStateStopped
		}, false},
		{"rebuilding", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			e.Status.ReplicaModeMap[r.Name] = longhorn.ReplicaModeWO
		}, false},
		{"missing replica", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) { v.Spec.NumberOfReplicas = 2 }, false},
		{"healthy DR without restore status", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			e.Spec.RequestedBackupRestore = ""
			e.Status.LastRestoredBackup = ""
			e.Status.RestoreStatus = nil
		}, true},
		{"healthy DR restoring a new backup", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			e.Spec.RequestedBackupRestore = "backup-new"
			e.Status.RestoreStatus["tcp://10.0.0.1:20001"].IsRestoring = true
		}, true},
		{"healthy DR with a restore error", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			e.Status.RestoreStatus["tcp://10.0.0.1:20001"].Error = "restore failed"
		}, true},
		{"stale backend address", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			e.Status.CurrentReplicaAddressMap[r.Name] = "10.0.0.2:20001"
		}, false},
		{"unrelated detached DR", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			v.Status.State = longhorn.VolumeStateDetached
			v.Status.CurrentNodeID = ""
			v.Status.CurrentEngineNodeID = ""
			e.Spec.NodeID = TestNode2
			r.Spec.NodeID = TestNode2
		}, true},
		{"deleted DR", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			now := metav1.Now()
			v.DeletionTimestamp = &now
			v.Status.State = longhorn.VolumeStateDetached
		}, true},
		{"regular detached volume", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			v.Spec.Standby = false
			v.Status.IsStandby = false
			v.Status.State = longhorn.VolumeStateDetached
		}, true},
		{"DR activation pending still waits for recovery", func(v *longhorn.Volume, e *longhorn.Engine, r *longhorn.Replica) {
			v.Spec.Standby = false
			e.Status.ReplicaModeMap[r.Name] = longhorn.ReplicaModeWO
		}, false},
	}
	for _, tc := range cases {
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		factories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, factories, TestNode1)
		c.Assert(err, IsNil)
		v, e, r := newRecoveredDRVolumeForUpgrade()
		tc.change(v, e, r)
		c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(v), IsNil)
		c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer().Add(e), IsNil)
		c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer().Add(r), IsNil)
		imu := newInstanceManagerUpgrade("imu-dr", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes)
		c.Assert(imuc.reconcileWaitingForHealthyVolumes(imu, logrus.NewEntry(logrus.StandardLogger())), IsNil, Commentf(tc.name))
		c.Assert(imu.Status.State == longhorn.InstanceManagerUpgradeStateCompleted, Equals, tc.complete, Commentf(tc.name))
	}
}

func newRecoveredDRVolumeForUpgrade() (*longhorn.Volume, *longhorn.Engine, *longhorn.Replica) {
	v := newVolume("dr-volume", 1)
	v.Namespace = TestNamespace
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.Standby = true
	v.Spec.Frontend = longhorn.VolumeFrontendEmpty
	v.Status.IsStandby = true
	v.Status.State = longhorn.VolumeStateAttached
	v.Status.Robustness = longhorn.VolumeRobustnessHealthy
	v.Status.CurrentNodeID = TestNode1
	v.Status.CurrentEngineNodeID = TestNode1
	e := newEngineForVolume(v)
	e.Spec.NodeID = TestNode1
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.RequestedBackupRestore = "backup-current"
	e.Status.LastRestoredBackup = "backup-current"
	e.Status.CurrentState = longhorn.InstanceStateRunning
	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Namespace = TestNamespace
	r.Spec.DataEngine = longhorn.DataEngineTypeV2
	r.Status.CurrentState = longhorn.InstanceStateRunning
	r.Status.StorageIP = "10.0.0.1"
	r.Status.Port = 20001
	e.Spec.ReplicaAddressMap = map[string]string{r.Name: "10.0.0.1:20001"}
	e.Status.CurrentReplicaAddressMap = map[string]string{r.Name: "10.0.0.1:20001"}
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{r.Name: longhorn.ReplicaModeRW}
	e.Status.RestoreStatus = map[string]*longhorn.RestoreStatus{"tcp://10.0.0.1:20001": {LastRestored: "backup-current", Progress: 100, State: "complete"}}
	return v, e, r
}

func (s *TestSuite) TestDRVolumeRecoveryCannotBypassCompletion(c *C) {
	for _, tc := range []struct {
		state         longhorn.InstanceManagerUpgradeState
		beforeUpgrade bool
		unsupported   bool
	}{
		{longhorn.InstanceManagerUpgradeStatePending, false, false},
		{longhorn.InstanceManagerUpgradeStateWaitingForSourceIM, false, false},
		{longhorn.InstanceManagerUpgradeStatePending, true, false},
		{longhorn.InstanceManagerUpgradeStatePending, true, true},
	} {
		state := tc.state
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		factories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, factories, TestNode1)
		c.Assert(err, IsNil)
		v, e, r := newRecoveredDRVolumeForUpgrade()
		v.Status.Robustness = longhorn.VolumeRobustnessDegraded
		vi := factories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
		c.Assert(vi.Add(v), IsNil)
		c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer().Add(e), IsNil)
		c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer().Add(r), IsNil)
		if tc.beforeUpgrade && !tc.unsupported {
			remote := newReplicaForVolume(v, e, TestNode2, TestDiskID1)
			remote.Namespace = TestNamespace
			remote.Status.CurrentState = longhorn.InstanceStateStopped
			remote.Spec.FailedAt = util.Now()
			c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer().Add(remote), IsNil)
		}
		im := newInstanceManager("im-source", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
		if tc.beforeUpgrade {
			im.Spec.Image = TestInstanceManagerImage
		}
		c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer().Add(im), IsNil)
		pod := newPod(&corev1.PodStatus{Phase: corev1.PodRunning, PodIP: TestIP1}, im.Name, TestNamespace, TestNode1)
		pod.Spec.Containers = []corev1.Container{{Name: "instance-manager", Image: im.Spec.Image}}
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "instance-manager", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(time.Now().Add(-2 * time.Minute))}}}}
		c.Assert(factories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer().Add(pod), IsNil)
		node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node), IsNil)
		imu := newInstanceManagerUpgrade("imu-dr", TestNode1, TestExtraInstanceManagerImage, state)
		imu.Status.StartedAt = time.Now().Add(-3 * time.Minute).UTC().Format(time.RFC3339)
		log := logrus.NewEntry(logrus.StandardLogger())
		if state == longhorn.InstanceManagerUpgradeStatePending {
			c.Assert(imuc.reconcilePending(imu, log), IsNil)
		} else {
			c.Assert(imuc.reconcileWaitingForSourceIM(imu, log), IsNil)
		}
		if tc.beforeUpgrade {
			if tc.unsupported {
				c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateFailed)
				c.Assert(imu.Status.ErrorMsg, Matches, ".*DR volume.*no replica outside upgrade node.*")
			} else {
				c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStatePending)
			}
			c.Assert(imu.Status.StartedAt, Not(Equals), "")
			c.Assert(lhClient.Actions(), HasLen, 0)
			continue
		}
		c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes)
		c.Assert(imuc.reconcileWaitingForHealthyVolumes(imu, log), IsNil)
		c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes)
		v = v.DeepCopy()
		v.Status.Robustness = longhorn.VolumeRobustnessHealthy
		c.Assert(vi.Update(v), IsNil)
		c.Assert(imuc.reconcileWaitingForHealthyVolumes(imu, log), IsNil)
		c.Assert(imu.Status.State, Equals, longhorn.InstanceManagerUpgradeStateCompleted)
	}
}

func (s *TestSuite) TestValidateNodeSupportsLiveUpgradeDRReplicaTopology(c *C) {
	cases := []struct {
		name           string
		nodes          []string
		engineNode     string
		remoteDeleting bool
		remoteFailed   bool
		unsupported    bool
	}{
		{"single replica", []string{TestNode1}, TestNode1, false, false, true},
		{"co-located replicas", []string{TestNode1, TestNode1, TestNode1}, TestNode1, false, false, true},
		{"replica-only node", []string{TestNode1}, TestNode2, false, false, true},
		{"unscheduled replica is not a remote replica", []string{TestNode1, ""}, TestNode1, false, false, true},
		{"deleting remote replica", []string{TestNode1, TestNode2}, TestNode1, true, false, true},
		{"replicas on different nodes", []string{TestNode1, TestNode2}, TestNode1, false, false, false},
		{"replica-only node with remote replica", []string{TestNode1, TestNode2}, TestNode2, false, false, false},
		{"temporarily failed remote replica waits for health", []string{TestNode1, TestNode2}, TestNode1, false, true, false},
		{"unrelated single-replica DR", []string{TestNode2}, TestNode2, false, false, false},
	}
	for _, tc := range cases {
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		factories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		imuc, err := newTestInstanceManagerUpgradeController(lhClient, kubeClient, extensionsClient, factories, TestNode1)
		c.Assert(err, IsNil)
		v, e, _ := newRecoveredDRVolumeForUpgrade()
		v.Spec.NumberOfReplicas = len(tc.nodes)
		v.Status.CurrentNodeID = tc.engineNode
		v.Status.CurrentEngineNodeID = tc.engineNode
		c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(v), IsNil)
		for _, nodeID := range tc.nodes {
			r := newReplicaForVolume(v, e, nodeID, TestDiskID1)
			r.Namespace = TestNamespace
			if nodeID == TestNode2 && tc.remoteDeleting {
				now := metav1.Now()
				r.DeletionTimestamp = &now
			}
			if nodeID == TestNode2 && tc.remoteFailed {
				r.Spec.FailedAt = util.Now()
				r.Status.CurrentState = longhorn.InstanceStateError
			}
			c.Assert(factories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer().Add(r), IsNil)
		}
		err = imuc.validateNodeSupportsLiveUpgrade(TestNode1)
		if tc.unsupported {
			c.Assert(errors.Is(err, errUpgradeUnsupported), Equals, true, Commentf(tc.name))
			c.Assert(err.Error(), Matches, ".*DR volume.*no replica outside upgrade node.*", Commentf(tc.name))
		} else {
			c.Assert(err, IsNil, Commentf(tc.name))
		}
	}
}
