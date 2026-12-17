package controller

import (
	"context"
	"fmt"
	"maps"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	. "gopkg.in/check.v1"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stesting "k8s.io/client-go/testing"

	"github.com/longhorn/backupstore"

	imutil "github.com/longhorn/longhorn-instance-manager/pkg/util"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/scheduler"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func getVolumeLabelSelector(volumeName string) string {
	return "longhornvolume=" + volumeName
}

func setVolumeConditionWithoutTimestamp(originConditions []longhorn.Condition, conditionType string, conditionValue longhorn.ConditionStatus, reason, message string) []longhorn.Condition {
	return types.SetConditionWithoutTimestamp(originConditions, conditionType, conditionValue, reason, message)
}

func initSettingsNameValue(name, value string) *longhorn.Setting {
	setting := &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
		Value: value,
	}
	return setting
}

func newTestVolumeController(lhClient *lhfake.Clientset, kubeClient *fake.Clientset, extensionsClient *apiextensionsfake.Clientset,
	informerFactories *util.InformerFactories, controllerID string) (*VolumeController, error) {
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	proxyConnCounter := util.NewAtomicCounter()

	logger := logrus.StandardLogger()

	vc, err := NewVolumeController(logger, ds, scheme.Scheme, kubeClient, TestNamespace, controllerID, TestShareManagerImage, proxyConnCounter)
	if err != nil {
		return nil, err
	}

	fakeRecorder := record.NewFakeRecorder(100)
	vc.eventRecorder = fakeRecorder
	for index := range vc.cacheSyncs {
		vc.cacheSyncs[index] = alwaysReady
	}
	vc.nowHandler = getTestNow

	return vc, nil
}

func (s *TestSuite) TestGetPlannedDetachedReplicasForVolume(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	imuIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagerUpgrades().Informer().GetIndexer()
	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	volume := newVolume(TestVolumeName, 3)
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Status.State = longhorn.VolumeStateAttached

	imu := newInstanceManagerUpgrade("imu-test", TestNode1, TestExtraInstanceManagerImage, longhorn.InstanceManagerUpgradeStateWaitingForSourceIM)
	imu.Status.PlannedDetachedReplicas = map[string][]longhorn.PlannedDetachedReplica{
		TestVolumeName: {
			{
				Name:    "replica-on-upgrading-node",
				Address: "10.0.0.1:20001",
			},
		},
	}
	err = imuIndexer.Add(imu)
	c.Assert(err, IsNil)

	planned, err := vc.getPlannedDetachedReplicasForVolume(volume)
	c.Assert(err, IsNil)
	_, ok := planned["replica-on-upgrading-node"]
	c.Assert(ok, Equals, true)

	for _, state := range []longhorn.VolumeState{
		longhorn.VolumeStateAttaching,
		longhorn.VolumeStateDetaching,
	} {
		volume.Status.State = state
		planned, err = vc.getPlannedDetachedReplicasForVolume(volume)
		c.Assert(err, IsNil)
		_, ok = planned["replica-on-upgrading-node"]
		c.Assert(ok, Equals, true)
	}

	volume.Status.State = longhorn.VolumeStateDetached
	planned, err = vc.getPlannedDetachedReplicasForVolume(volume)
	c.Assert(err, IsNil)
	c.Assert(planned, HasLen, 0)

	volume.Status.State = longhorn.VolumeStateAttached
	imu.Status.State = longhorn.InstanceManagerUpgradeStateWaitingForHealthyVolumes
	err = imuIndexer.Update(imu)
	c.Assert(err, IsNil)

	planned, err = vc.getPlannedDetachedReplicasForVolume(volume)
	c.Assert(err, IsNil)
	c.Assert(planned, HasLen, 0)

	imu.Status.State = longhorn.InstanceManagerUpgradeStateRelocatingEngines
	imu.Status.Engines = map[string]longhorn.EngineRelocation{
		TestVolumeName: {
			OriginalNodeID:  TestNode1,
			TemporaryNodeID: TestNode2,
		},
	}
	volume.Status.CurrentEngineNodeID = TestNode1
	err = imuIndexer.Update(imu)
	c.Assert(err, IsNil)

	planned, err = vc.getPlannedDetachedReplicasForVolume(volume)
	c.Assert(err, IsNil)
	_, ok = planned["replica-on-upgrading-node"]
	c.Assert(ok, Equals, true)

	otherVolume := newVolume("other-volume", 3)
	otherVolume.Spec.DataEngine = longhorn.DataEngineTypeV2
	otherVolume.Status.State = longhorn.VolumeStateAttached
	imu.Status.PlannedDetachedReplicas[otherVolume.Name] = []longhorn.PlannedDetachedReplica{{
		Name: "replica-on-other-volume",
	}}
	err = imuIndexer.Update(imu)
	c.Assert(err, IsNil)

	planned, err = vc.getPlannedDetachedReplicasForVolume(otherVolume)
	c.Assert(err, IsNil)
	_, ok = planned["replica-on-other-volume"]
	c.Assert(ok, Equals, true)
}

type VolumeTestCase struct {
	volume        *longhorn.Volume
	engines       map[string]*longhorn.Engine
	replicas      map[string]*longhorn.Replica
	nodes         []*longhorn.Node
	backingImages map[string]*longhorn.BackingImage
	engineImage   *longhorn.EngineImage

	expectVolume   *longhorn.Volume
	expectEngines  map[string]*longhorn.Engine
	expectReplicas map[string]*longhorn.Replica

	replicaNodeSoftAntiAffinity                 string
	volumeAutoSalvage                           string
	replicaReplenishmentWaitInterval            string
	allowVolumeCreationWithDegradedAvailability string
	// optional global setting to inject into fake client during test
	snapshotGlobalSetting *longhorn.Setting
}

func (s *TestSuite) TestVolumeLifeCycle(c *C) {
	testBackupURL := backupstore.EncodeBackupURL(TestBackupName, TestVolumeName, TestBackupTarget)

	var tc *VolumeTestCase
	testCases := map[string]*VolumeTestCase{}

	// We have to skip lister check for unit tests
	// Because the changes written through the API won't be reflected in the listers
	datastore.SkipListerCheck = true

	// normal volume creation
	tc = generateVolumeTestCaseTemplate()
	// default replica and engine objects will be copied by copyCurrentToExpect
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateCreating
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.volume.Status.Conditions = []longhorn.Condition{}
	tc.engines = nil
	tc.replicas = nil
	// Set replica node soft anti-affinity
	tc.replicaNodeSoftAntiAffinity = "true"
	testCases["volume create"] = tc

	// unable to create volume because no node to schedule
	tc = generateVolumeTestCaseTemplate()
	for i := range tc.nodes {
		tc.nodes[i].Spec.AllowScheduling = false
	}
	tc.copyCurrentToExpect()
	// replica object would not be created
	tc.replicas = nil
	// engine object would still be created
	tc.engines = nil
	for _, r := range tc.expectReplicas {
		r.Spec.NodeID = ""
		r.Spec.DiskID = ""
		r.Spec.DiskPath = ""
		r.Spec.DataDirectoryName = ""
	}
	tc.expectVolume.Status.State = longhorn.VolumeStateCreating
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessFaulted
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.expectVolume.Status.Conditions,
		longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusFalse, longhorn.VolumeConditionReasonReplicaSchedulingFailure,
		fmt.Sprintf("%s: %s", "precheck new replica failed", longhorn.ErrorReplicaScheduleNodeUnavailable))
	testCases["volume create - replica creation failure"] = tc

	// unable to create volume because no node to schedule
	tc = generateVolumeTestCaseTemplate()
	for i := range tc.nodes {
		tc.nodes[i].Spec.AllowScheduling = false
	}
	tc.copyCurrentToExpect()
	// engine object would still be created
	tc.engines = nil
	for _, r := range tc.expectReplicas {
		r.Spec.NodeID = ""
		r.Spec.DiskID = ""
		r.Spec.DiskPath = ""
		r.Spec.DataDirectoryName = ""
	}
	// replica object is already created
	tc.replicas = tc.expectReplicas

	tc.expectVolume.Status.State = longhorn.VolumeStateCreating
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.expectVolume.Status.Conditions,
		longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusFalse, longhorn.VolumeConditionReasonReplicaSchedulingFailure, longhorn.ErrorReplicaScheduleNodeUnavailable)
	testCases["volume create - replica scheduling failure"] = tc

	// replica scheduling waits for the volume anti-affinity terms of the pod
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.VolumeAntiAffinity = longhorn.VolumeAntiAffinityEnabled
	tc.volume.Spec.InheritedVolumeAntiAffinity = &longhorn.InheritedVolumeAntiAffinity{PendingInheritance: true}
	tc.copyCurrentToExpect()
	tc.engines = nil
	for _, r := range tc.expectReplicas {
		r.Spec.NodeID = ""
		r.Spec.DiskID = ""
		r.Spec.DiskPath = ""
		r.Spec.DataDirectoryName = ""
	}
	tc.replicas = tc.expectReplicas
	tc.expectVolume.Status.State = longhorn.VolumeStateCreating
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.expectVolume.Status.Conditions,
		longhorn.VolumeConditionTypeScheduled, longhorn.ConditionStatusFalse,
		longhorn.VolumeConditionReasonWaitingForVolumeAntiAffinityFromPod, longhorn.ErrorReplicaScheduleVolumeAntiAffinityPending)
	testCases["volume create - replica scheduling waits for volume anti-affinity terms"] = tc

	// detaching after creation
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Status.State = longhorn.VolumeStateCreating
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	tc.expectVolume.Status.State = longhorn.VolumeStateDetaching
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	testCases["volume detaching after being created"] = tc

	// after creation, volume in detached state
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Status.State = longhorn.VolumeStateDetaching
	for _, e := range tc.engines {
		e.Status.CurrentState = longhorn.InstanceStateStopped
	}
	for _, r := range tc.replicas {
		r.Status.CurrentState = longhorn.InstanceStateStopped
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	tc.expectVolume.Status.State = longhorn.VolumeStateDetached
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	testCases["volume detached"] = tc

	// v1 detach should not touch v2-only engine node status
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Status.State = longhorn.VolumeStateDetaching
	tc.volume.Status.CurrentEngineNodeID = TestNode1
	for _, e := range tc.engines {
		e.Status.CurrentState = longhorn.InstanceStateStopped
	}
	for _, r := range tc.replicas {
		r.Status.CurrentState = longhorn.InstanceStateStopped
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	tc.expectVolume.Status.State = longhorn.VolumeStateDetached
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	testCases["volume detached keeps current engine node id for v1"] = tc

	// volume attaching, start replicas
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	for _, r := range tc.replicas {
		r.Status.CurrentState = longhorn.InstanceStateStopped
	}
	tc.volume.Status.State = longhorn.VolumeStateDetached
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateAttaching
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	// replicas will be started first
	// engine will be started only after all the replicas are running
	for _, r := range tc.expectReplicas {
		r.Spec.DesireState = longhorn.InstanceStateRunning
	}
	testCases["volume attaching - start replicas"] = tc

	// volume attaching, start engine
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	for _, r := range tc.replicas {
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Status.CurrentState = longhorn.InstanceStateRunning
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
	}
	tc.volume.Status.State = longhorn.VolumeStateAttaching
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateAttaching
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	for _, e := range tc.expectEngines {
		e.Spec.NodeID = tc.volume.Spec.NodeID
		e.Spec.DesireState = longhorn.InstanceStateRunning
	}
	for name, r := range tc.expectReplicas {
		// TODO update to r.Spec.AssociatedEngine
		for _, e := range tc.expectEngines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
		}
	}
	testCases["volume attaching - start controller"] = tc

	// volume attached
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttaching

	for _, e := range tc.engines {
		e.Spec.NodeID = tc.volume.Spec.NodeID
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = randomIP()
		e.Status.StorageIP = e.Status.IP
		e.Status.Port = randomPort()
		e.Status.Endpoint = "/dev/" + tc.volume.Name
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
	}
	for name, r := range tc.replicas {
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Status.CurrentState = longhorn.InstanceStateRunning
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		// TODO update to r.Spec.AssociatedEngine
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeRW
		}
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateAttached
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.CurrentNodeID = tc.volume.Spec.NodeID
	for _, r := range tc.expectReplicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
	}
	testCases["volume attached"] = tc

	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = false
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Status.State = longhorn.VolumeStateAttaching
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.RestoreRequired = true
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	for _, e := range tc.engines {
		e.Spec.BackupVolume = TestBackupVolumeName
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
	}
	for _, r := range tc.replicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Spec.Image = TestEngineImage
		r.Status.CurrentState = longhorn.InstanceStateRunning
		r.Status.CurrentImage = TestEngineImage
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.FrontendDisabled = true
	for _, e := range tc.expectEngines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.BackupVolume = TestBackupVolumeName
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Spec.DisableFrontend = true
	}
	for name, r := range tc.expectReplicas {
		for _, e := range tc.expectEngines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
		}
	}
	// Set replica node soft anti-affinity
	tc.replicaNodeSoftAntiAffinity = "true"
	testCases["restored volume is automatically attaching after creation"] = tc

	// Newly restored volume changed from attaching to attached
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = false
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Status.State = longhorn.VolumeStateAttaching
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.RestoreRequired = true
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	for _, e := range tc.engines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.BackupVolume = TestBackupVolumeName
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Spec.DisableFrontend = true
		e.Status.OwnerID = TestNode1
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = randomIP()
		e.Status.StorageIP = e.Status.IP
		e.Status.Port = randomPort()
		e.Status.Endpoint = "/dev/" + tc.volume.Name
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
	}
	for name, r := range tc.replicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Spec.Image = TestEngineImage
		r.Status.CurrentState = longhorn.InstanceStateRunning
		r.Status.CurrentImage = TestEngineImage
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeRW
		}
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.FrontendDisabled = true
	tc.expectVolume.Status.State = longhorn.VolumeStateAttached
	tc.expectVolume.Status.CurrentNodeID = TestNode1
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress, "")
	testCases["newly restored volume attaching to attached"] = tc

	// Newly restored volume is waiting for restoration completed
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = false
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.OwnerID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	tc.volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.FrontendDisabled = true
	tc.volume.Status.RestoreRequired = true
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress, "")
	for _, e := range tc.engines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.BackupVolume = TestBackupVolumeName
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Spec.DisableFrontend = true
		e.Status.OwnerID = TestNode1
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = randomIP()
		e.Status.StorageIP = e.Status.IP
		e.Status.Port = randomPort()
		e.Status.Endpoint = "/dev/" + tc.volume.Name
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
		e.Status.LastRestoredBackup = ""
	}
	for name, r := range tc.replicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Status.CurrentState = longhorn.InstanceStateRunning
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeRW
		}
	}
	tc.copyCurrentToExpect()
	testCases["newly restored volume is waiting for restoration completed"] = tc

	// Newly restored volume keeps retrying after an engine-level restore error
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = false
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.OwnerID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	tc.volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.FrontendDisabled = true
	tc.volume.Status.RestoreRequired = true
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress, "")
	for _, e := range tc.engines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.BackupVolume = TestBackupVolumeName
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Spec.DisableFrontend = true
		e.Status.OwnerID = TestNode1
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = randomIP()
		e.Status.StorageIP = e.Status.IP
		e.Status.Port = randomPort()
		e.Status.Endpoint = "/dev/" + tc.volume.Name
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
		e.Status.LastRestoredBackup = ""
		e.Status.EngineRestoreError = "failed to sync the volume device"
	}
	for name, r := range tc.replicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Status.CurrentState = longhorn.InstanceStateRunning
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeRW
		}
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress,
		"Restore is being retried after an engine-level error: failed to sync the volume device")
	testCases["newly restored volume keeps retrying after an engine-level restore error"] = tc

	// try to detach newly restored volume after restoration completed
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = ""
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = false
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Status.OwnerID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	tc.volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.FrontendDisabled = true
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress, "")
	for _, e := range tc.engines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.BackupVolume = TestBackupVolumeName
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Spec.DisableFrontend = tc.volume.Status.FrontendDisabled
		e.Status.OwnerID = TestNode1
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = randomIP()
		e.Status.StorageIP = e.Status.IP
		e.Status.Port = randomPort()
		e.Status.Endpoint = "/dev/" + tc.volume.Name
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
		e.Status.LastRestoredBackup = TestBackupName
	}
	for name, r := range tc.replicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Status.CurrentState = longhorn.InstanceStateRunning
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeRW
		}
	}
	tc.copyCurrentToExpect()
	for _, e := range tc.expectEngines {
		e.Spec.NodeID = ""
		e.Spec.DesireState = longhorn.InstanceStateStopped
		e.Spec.BackupVolume = ""
		e.Spec.RequestedBackupRestore = ""
	}
	tc.expectVolume.Spec.NodeID = ""
	tc.expectVolume.Spec.DisableFrontend = true
	tc.expectVolume.Status.CurrentNodeID = TestNode1
	tc.expectVolume.Status.State = longhorn.VolumeStateDetaching
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	tc.expectVolume.Status.FrontendDisabled = true
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.expectVolume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	for _, r := range tc.expectReplicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
	}
	testCases["try to detach newly restored volume after restoration completed"] = tc

	// newly restored volume is being detaching after restoration completed
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = ""
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = false
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Status.OwnerID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateDetaching
	tc.volume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.FrontendDisabled = true
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	for _, e := range tc.engines {
		e.Spec.NodeID = ""
		e.Spec.DesireState = longhorn.InstanceStateStopped
		e.Spec.BackupVolume = ""
		e.Spec.RequestedBackupRestore = ""
		e.Status.OwnerID = TestNode1
		e.Status.CurrentState = longhorn.InstanceStateStopped
		e.Status.IP = ""
		e.Status.StorageIP = ""
		e.Status.Port = 0
		e.Status.Endpoint = ""
		e.Status.CurrentImage = ""
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
		e.Status.LastRestoredBackup = ""
	}
	for name, r := range tc.replicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		r.Spec.DesireState = longhorn.InstanceStateStopped
		r.Status.CurrentState = longhorn.InstanceStateRunning
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
		}
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Spec.NodeID = ""
	tc.expectVolume.Spec.DisableFrontend = true
	tc.expectVolume.Status.CurrentNodeID = TestNode1
	tc.expectVolume.Status.State = longhorn.VolumeStateDetaching
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	for _, r := range tc.expectReplicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
	}
	testCases["newly restored volume is being detaching after restoration completed"] = tc

	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = false
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Spec.Image = TestEngineImage
	tc.volume.Status.OwnerID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	tc.volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.FrontendDisabled = true
	tc.volume.Status.RestoreRequired = true
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress, "")
	for _, e := range tc.engines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.BackupVolume = TestBackupVolumeName
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Spec.Image = TestEngineImage
		e.Status.OwnerID = TestNode1
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = randomIP()
		e.Status.StorageIP = e.Status.IP
		e.Status.Port = randomPort()
		e.Status.Endpoint = "/dev/" + tc.volume.Name
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
		e.Status.LastRestoredBackup = TestBackupName
		e.Status.CurrentImage = TestEngineImage
	}
	// Pick up one replica as the failed replica
	failedReplicaName := ""
	for name := range tc.replicas {
		failedReplicaName = name
		break
	}
	for name, r := range tc.replicas {
		r.Spec.NodeID = TestNode1
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Spec.DesireState = longhorn.InstanceStateRunning
		if name != failedReplicaName {
			r.Status.CurrentState = longhorn.InstanceStateRunning
			r.Status.IP = randomIP()
			r.Status.StorageIP = r.Status.IP
			r.Status.Port = randomPort()
		} else {
			r.Status.CurrentState = longhorn.InstanceStateError
		}
		for _, e := range tc.engines {
			e.Spec.DisableFrontend = true
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			if name != failedReplicaName {
				e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeRW
			} else {
				e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeERR
			}
		}
	}
	tc.allowVolumeCreationWithDegradedAvailability = "false"
	tc.copyCurrentToExpect()
	newReplicaMap := map[string]*longhorn.Replica{}
	for name, r := range tc.replicas {
		if name != failedReplicaName {
			newReplicaMap[name] = r
		}
	}
	tc.expectReplicas = newReplicaMap
	for _, e := range tc.expectEngines {
		delete(e.Spec.ReplicaAddressMap, failedReplicaName)
		e.Spec.LogRequested = true
	}
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessDegraded
	tc.expectVolume.Status.LastDegradedAt = getTestNow()
	testCases["the restored volume keeps and wait for the rebuild after the restoration completed"] = tc

	// try to update the volume as Faulted if all replicas failed to restore data
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = ""
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = true
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.FrontendDisabled = true
	tc.volume.Status.OwnerID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	tc.volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.RestoreRequired = true
	tc.volume.Status.IsStandby = true
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress, "")
	for _, e := range tc.engines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.BackupVolume = TestBackupVolumeName
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Spec.DisableFrontend = tc.volume.Status.FrontendDisabled
		e.Status.OwnerID = TestNode1
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = randomIP()
		e.Status.StorageIP = e.Status.IP
		e.Status.Port = randomPort()
		e.Status.Endpoint = "/dev/" + tc.volume.Name
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
		e.Status.LastRestoredBackup = TestBackupName
	}
	for name, r := range tc.replicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Status.CurrentState = longhorn.InstanceStateRunning
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeRW
			if e.Status.RestoreStatus == nil {
				e.Status.RestoreStatus = map[string]*longhorn.RestoreStatus{}
			}
			e.Status.RestoreStatus[name] = &longhorn.RestoreStatus{
				Error: "Test restore error",
			}
		}
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Spec.NodeID = ""
	tc.expectVolume.Spec.DisableFrontend = true
	tc.expectVolume.Status.CurrentNodeID = TestNode1
	tc.expectVolume.Status.State = longhorn.VolumeStateDetaching
	tc.expectVolume.Status.FrontendDisabled = true
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessFaulted
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.expectVolume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, longhorn.VolumeConditionReasonRestoreFailure, "All replica restore failed and the volume became Faulted")
	for _, e := range tc.expectEngines {
		e.Spec.NodeID = ""
		e.Spec.DesireState = longhorn.InstanceStateStopped
		e.Spec.LogRequested = true
		e.Spec.RequestedBackupRestore = ""
	}
	for _, r := range tc.expectReplicas {
		r.Spec.FailedAt = getTestNow()
		r.Spec.LastFailedAt = r.Spec.FailedAt
		r.Spec.DesireState = longhorn.InstanceStateStopped
		r.Spec.LogRequested = true
	}
	testCases["newly restored volume becomes faulted after all replica error"] = tc

	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = true
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Status.CurrentNodeID = ""
	tc.volume.Status.State = longhorn.VolumeStateAttaching
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.FrontendDisabled = true
	tc.volume.Status.RestoreRequired = true
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.IsStandby = true
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress, "")
	for _, e := range tc.engines {
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Spec.BackupVolume = TestBackupVolumeName
	}
	for _, r := range tc.replicas {
		r.Spec.HealthyAt = ""
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.CurrentState = longhorn.InstanceStateStopped
	}
	tc.copyCurrentToExpect()
	for _, e := range tc.expectEngines {
		e.Spec.RequestedBackupRestore = TestBackupName
	}
	for _, r := range tc.expectReplicas {
		r.Spec.DesireState = longhorn.InstanceStateRunning
	}
	testCases["new standby volume is automatically attaching"] = tc

	// New standby volume changed from attaching to attached, and it's not automatically detached
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Spec.FromBackup = testBackupURL
	tc.volume.Spec.Standby = true
	tc.volume.Spec.DisableFrontend = true
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.LastBackup = TestBackupName
	tc.volume.Status.FrontendDisabled = true
	tc.volume.Status.RestoreRequired = true
	tc.volume.Status.RestoreInitiated = true
	tc.volume.Status.IsStandby = true
	tc.volume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusTrue, longhorn.VolumeConditionReasonRestoreInProgress, "")
	for _, e := range tc.engines {
		e.Spec.NodeID = tc.volume.Status.CurrentNodeID
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.BackupVolume = TestBackupVolumeName
		e.Spec.RequestedBackupRestore = TestBackupName
		e.Spec.DisableFrontend = tc.volume.Status.FrontendDisabled
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = randomIP()
		e.Status.StorageIP = e.Status.IP
		e.Status.Port = randomPort()
		e.Status.Endpoint = "/dev/" + tc.volume.Name
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
		e.Status.LastRestoredBackup = TestBackupName
	}
	for name, r := range tc.replicas {
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Status.CurrentState = longhorn.InstanceStateRunning
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeRW
		}
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateAttached
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessHealthy
	testCases["standby volume is not automatically detached"] = tc

	// volume detaching - stop engine
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = ""
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	for _, e := range tc.engines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = randomIP()
		e.Status.StorageIP = e.Status.IP
		e.Status.Port = randomPort()
		e.Status.Endpoint = "/dev/" + tc.volume.Name
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
	}
	for name, r := range tc.replicas {
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.CurrentState = longhorn.InstanceStateRunning
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		// TODO update to r.Spec.AssociatedEngine
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			e.Status.ReplicaModeMap[name] = longhorn.ReplicaModeRW
		}
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateDetaching
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	for _, e := range tc.expectEngines {
		e.Spec.NodeID = ""
		e.Spec.DesireState = longhorn.InstanceStateStopped
	}
	testCases["volume detaching - stop engine"] = tc

	// volume detaching - stop replicas
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = ""
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	for _, e := range tc.engines {
		e.Spec.NodeID = ""
		e.Status.CurrentState = longhorn.InstanceStateStopped
	}
	for name, r := range tc.replicas {
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.CurrentState = longhorn.InstanceStateRunning
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		// TODO update to r.Spec.AssociatedEngine
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
		}
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateDetaching
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	for _, r := range tc.expectReplicas {
		r.Spec.DesireState = longhorn.InstanceStateStopped
	}
	testCases["volume detaching - stop replicas"] = tc

	// volume deleting
	tc = generateVolumeTestCaseTemplate()
	now := metav1.NewTime(time.Now())
	tc.volume.SetDeletionTimestamp(&now)
	tc.volume.Status.Conditions = []longhorn.Condition{}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateDeleting
	tc.expectEngines = nil
	tc.expectReplicas = nil
	testCases["volume deleting"] = tc

	// volume attaching, start replicas, one node down
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateDetached
	tc.volume.Spec.StaleReplicaTimeout = 1<<24 - 1
	tc.nodes[1] = newNode(TestNode2, TestNamespace, false, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonKubernetesNodeGone))
	for _, r := range tc.replicas {
		// Assume the volume is previously attached then detached.
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.CurrentState = longhorn.InstanceStateStopped
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.CurrentNodeID = ""
	tc.expectVolume.Status.State = longhorn.VolumeStateAttaching
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	for _, r := range tc.expectReplicas {
		if r.Spec.NodeID == TestNode2 {
			r.Spec.DesireState = longhorn.InstanceStateStopped
			r.Spec.FailedAt = getTestNow()
			r.Spec.LastFailedAt = r.Spec.FailedAt
		} else {
			r.Spec.DesireState = longhorn.InstanceStateRunning
		}
	}
	testCases["volume attaching - start replicas - node failed"] = tc

	// Disable revision counter
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Status.OwnerID = TestNode1
	tc.volume.Status.CurrentNodeID = ""

	// Since default node 2 is scheduling disabled,
	// enable node soft anti-affinity for 2 replicas.
	tc.replicaNodeSoftAntiAffinity = "true"
	tc.volume.Spec.RevisionCounterDisabled = true
	tc.copyCurrentToExpect()
	tc.engines = nil
	tc.replicas = nil

	tc.expectVolume.Status.State = longhorn.VolumeStateCreating
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.CurrentNodeID = ""
	expectEngines := map[string]*longhorn.Engine{}
	for _, e := range tc.expectEngines {
		e.Spec.RevisionCounterDisabled = true
		expectEngines[e.Name] = e
	}
	tc.expectEngines = expectEngines
	expectRs := map[string]*longhorn.Replica{}
	for _, r := range tc.expectReplicas {
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Spec.RevisionCounterDisabled = true
		expectRs[r.Name] = r
	}
	tc.expectReplicas = expectRs

	testCases["volume revision counter disabled - engine and replica revision counter disabled"] = tc

	// Salvage Requested
	tc = generateVolumeTestCaseTemplate()
	// volume is Faulted and the VA controller already unset spec.NodeID for this volume
	tc.volume.Spec.NodeID = ""
	tc.volume.Spec.RevisionCounterDisabled = true
	tc.volume.Status.State = longhorn.VolumeStateDetached
	tc.volume.Status.Robustness = longhorn.VolumeRobustnessFaulted
	tc.volume.Status.CurrentNodeID = ""
	tc.volumeAutoSalvage = "true"

	for _, e := range tc.engines {
		e.Status.CurrentState = longhorn.InstanceStateStopped
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
		e.Status.SalvageExecuted = false
		e.Spec.DesireState = longhorn.InstanceStateStopped
	}
	for _, r := range tc.replicas {
		r.Status.CurrentState = longhorn.InstanceStateStopped
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Spec.FailedAt = getTestNow()
		r.Spec.LastFailedAt = r.Spec.FailedAt
		r.Spec.DesireState = longhorn.InstanceStateStopped
	}

	tc.copyCurrentToExpect()

	expectEngines = map[string]*longhorn.Engine{}
	for _, e := range tc.expectEngines {
		e.Spec.SalvageRequested = true
		expectEngines[e.Name] = e
	}
	tc.expectEngines = expectEngines

	expectRs = map[string]*longhorn.Replica{}
	for _, r := range tc.expectReplicas {
		r.Spec.DesireState = longhorn.InstanceStateStopped
		r.Spec.FailedAt = ""
		// r.Spec.LastFailedAt will NOT be "".
		expectRs[r.Name] = r
	}
	tc.expectReplicas = expectRs

	tc.expectVolume.Status.State = longhorn.VolumeStateDetached
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.CurrentNodeID = ""
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	tc.expectVolume.Status.LastAutoSalvagedAt = getTestNow()
	tc.expectVolume.Status.RemountRequestedAt = getTestNow()

	testCases["volume salvage requested - all replica failed"] = tc

	// volume attaching, start replicas, manager restart
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Status.CurrentNodeID = ""
	tc.volume.Status.State = longhorn.VolumeStateDetached
	tc.nodes[1] = newNode(TestNode2, TestNamespace, false, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonManagerPodDown))
	for _, r := range tc.replicas {
		r.Status.CurrentState = longhorn.InstanceStateStopped
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateAttaching
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	expectRs = map[string]*longhorn.Replica{}
	for _, r := range tc.expectReplicas {
		r.Spec.DesireState = longhorn.InstanceStateRunning
		expectRs[r.Name] = r
	}
	tc.expectReplicas = expectRs
	testCases["volume attaching - start replicas - manager down"] = tc

	// restoring volume reattaching, stop replicas
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = ""
	tc.volume.Status.CurrentNodeID = ""
	tc.volume.Status.State = longhorn.VolumeStateDetaching
	for _, e := range tc.engines {
		e.Spec.NodeID = ""
		e.Status.CurrentState = longhorn.InstanceStateStopped
	}
	for name, r := range tc.replicas {
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		r.Status.CurrentState = longhorn.InstanceStateRunning
		r.Status.IP = randomIP()
		r.Status.StorageIP = r.Status.IP
		r.Status.Port = randomPort()
		for _, e := range tc.engines {
			e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
		}
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateDetaching
	tc.expectVolume.Status.Robustness = longhorn.VolumeRobustnessUnknown
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.volume.Status.Conditions,
		longhorn.VolumeConditionTypeRestore, longhorn.ConditionStatusFalse, "", "")
	for _, r := range tc.expectReplicas {
		r.Spec.DesireState = longhorn.InstanceStateStopped
	}
	testCases["restoring volume reattaching - stop replicas"] = tc

	// replica rebuilding - reuse failed replica
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	tc.volume.Status.Robustness = longhorn.VolumeRobustnessDegraded
	tc.volume.Status.LastDegradedAt = "2014-01-02T00:00:00Z"
	for _, e := range tc.engines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.Image = TestEngineImage
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.CurrentImage = TestEngineImage
		e.Status.CurrentSize = TestVolumeSize
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
	}
	var failedReplica *longhorn.Replica
	for name, r := range tc.replicas {
		if r.Spec.NodeID == TestNode1 {
			r.Spec.DesireState = longhorn.InstanceStateStopped
			r.Status.CurrentState = longhorn.InstanceStateStopped
			r.Spec.FailedAt = getTestNow()
			r.Spec.LastFailedAt = r.Spec.FailedAt
			failedReplica = r
		} else {
			r.Spec.DesireState = longhorn.InstanceStateRunning
			r.Status.CurrentState = longhorn.InstanceStateRunning
			r.Status.IP = randomIP()
			r.Status.StorageIP = r.Status.IP
			r.Status.Port = randomPort()
		}
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		for _, e := range tc.engines {
			if r.Spec.FailedAt == "" {
				e.Status.ReplicaModeMap[name] = "RW"
				e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			}
		}
	}
	tc.copyCurrentToExpect()
	for _, r := range tc.expectReplicas {
		if r.Name == failedReplica.Name {
			r.Spec.DesireState = longhorn.InstanceStateRunning
			r.Spec.FailedAt = ""
			// r.Spec.LastFailedAt will NOT be "".
			r.Spec.HealthyAt = ""
			// r.Spec.LastHealthyAt will NOT be "".
			r.Spec.RebuildRetryCount = 1
			break
		}
	}
	testCases["replica rebuilding - reuse failed replica"] = tc

	// replica rebuilding - delay replica replenishment
	tc = generateVolumeTestCaseTemplate()
	tc.volume.Spec.NodeID = TestNode1
	tc.volume.Status.CurrentImage = TestEngineImage
	tc.volume.Status.CurrentNodeID = TestNode1
	tc.volume.Status.State = longhorn.VolumeStateAttached
	tc.volume.Status.Robustness = longhorn.VolumeRobustnessDegraded
	tc.volume.Status.LastDegradedAt = getTestNow()
	for _, e := range tc.engines {
		e.Spec.NodeID = TestNode1
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Spec.Image = TestEngineImage
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.CurrentImage = TestEngineImage
		e.Status.CurrentSize = TestVolumeSize
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
	}
	failedReplica = nil
	for name, r := range tc.replicas {
		// The node of the failed node scheduling is disabled.
		// Hence the failed replica cannot reused.
		if r.Spec.NodeID == TestNode2 {
			r.Spec.DesireState = longhorn.InstanceStateStopped
			r.Status.CurrentState = longhorn.InstanceStateStopped
			r.Spec.FailedAt = time.Now().UTC().Format(time.RFC3339)
			r.Spec.LastFailedAt = r.Spec.FailedAt
			failedReplica = r
		} else {
			r.Spec.DesireState = longhorn.InstanceStateRunning
			r.Status.CurrentState = longhorn.InstanceStateRunning
			r.Status.IP = randomIP()
			r.Status.StorageIP = r.Status.IP
			r.Status.Port = randomPort()
		}
		r.Spec.HealthyAt = getTestNow()
		r.Spec.LastHealthyAt = r.Spec.HealthyAt
		for _, e := range tc.engines {
			if r.Spec.FailedAt == "" {
				e.Status.ReplicaModeMap[name] = "RW"
				e.Spec.ReplicaAddressMap[name] = imutil.GetURL(r.Status.StorageIP, r.Status.Port)
			}
		}
	}
	tc.replicaReplenishmentWaitInterval = strconv.Itoa(math.MaxInt32)
	tc.copyCurrentToExpect()
	testCases["replica rebuilding - delay replica replenishment"] = tc

	s.runTestCases(c, testCases)
}

// https://github.com/longhorn/longhorn/issues/14798
func (s *TestSuite) TestLiveUpgradeWithPendingMigration(c *C) {
	datastore.SkipListerCheck = true

	const oldImage = "longhorn-engine:old"

	// The engine already runs the new image, and the volume does not record it yet.
	newTestCase := func() (tc *VolumeTestCase, engine *longhorn.Engine) {
		tc = generateVolumeTestCaseTemplate()
		tc.replicaReplenishmentWaitInterval = strconv.Itoa(math.MaxInt32)
		tc.volume.Spec.AccessMode = longhorn.AccessModeReadWriteMany
		tc.volume.Spec.Migratable = true
		tc.volume.Spec.NumberOfReplicas = 3
		tc.volume.Spec.NodeID = TestNode1
		tc.volume.Spec.MigrationNodeID = TestNode2
		tc.volume.Status.CurrentNodeID = TestNode1
		tc.volume.Status.State = longhorn.VolumeStateAttached
		tc.volume.Status.Robustness = longhorn.VolumeRobustnessDegraded
		tc.volume.Status.LastDegradedAt = getTestNow()
		tc.volume.Status.CurrentImage = oldImage
		for _, engine = range tc.engines {
			engine.Spec.NodeID = TestNode1
			engine.Spec.DesireState = longhorn.InstanceStateRunning
			engine.Status.CurrentState = longhorn.InstanceStateRunning
			engine.Status.CurrentImage = TestEngineImage
			engine.Status.CurrentSize = TestVolumeSize
			engine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
			engine.Status.ReplicaTransitionTimeMap = map[string]string{}
		}
		for _, oldReplica := range maps.Clone(tc.replicas) {
			newReplica := newReplicaForVolume(tc.volume, engine, oldReplica.Spec.NodeID, oldReplica.Spec.DiskID)
			newReplica.Spec.DataDirectoryName = oldReplica.Spec.DataDirectoryName
			newReplica.Spec.Active = false
			tc.replicas[newReplica.Name] = newReplica
			oldReplica.Spec.Image = oldImage
			for _, r := range []*longhorn.Replica{oldReplica, newReplica} {
				r.Spec.DesireState = longhorn.InstanceStateRunning
				r.Spec.HealthyAt = getTestNow()
				r.Spec.LastHealthyAt = r.Spec.HealthyAt
				r.Status.CurrentState = longhorn.InstanceStateRunning
				r.Status.IP = randomIP()
				r.Status.StorageIP = r.Status.IP
				r.Status.Port = randomPort()
			}
			engine.Spec.ReplicaAddressMap[oldReplica.Name] = imutil.GetURL(oldReplica.Status.StorageIP, oldReplica.Status.Port)
			engine.Spec.UpgradedReplicaAddressMap[newReplica.Name] = imutil.GetURL(newReplica.Status.StorageIP, newReplica.Status.Port)
			engine.Status.ReplicaModeMap[newReplica.Name] = longhorn.ReplicaModeRW
			engine.Status.ReplicaTransitionTimeMap[newReplica.Name] = getTestNow()
		}
		return tc, engine
	}

	testCases := map[string]*VolumeTestCase{}

	tc, engine := newTestCase()
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.CurrentImage = TestEngineImage
	tc.expectEngines[engine.Name].Spec.ReplicaAddressMap = engine.Spec.UpgradedReplicaAddressMap
	tc.expectEngines[engine.Name].Spec.UpgradedReplicaAddressMap = map[string]string{}
	for _, r := range tc.expectReplicas {
		r.Spec.Active = r.Spec.Image == TestEngineImage
	}
	testCases["migration is not started in the sync that finishes the live upgrade"] = tc

	tc, engine = newTestCase()
	engine.Spec.ReplicaAddressMap = engine.Spec.UpgradedReplicaAddressMap
	engine.Spec.UpgradedReplicaAddressMap = map[string]string{}
	for _, r := range tc.replicas {
		r.Spec.Active = r.Spec.Image == TestEngineImage
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.CurrentImage = TestEngineImage
	testCases["finishing the live upgrade again keeps the replica address map"] = tc

	// The upgrade is finished, and the old replicas are still there because of the migration.
	tc, engine = newTestCase()
	tc.volume.Spec.MigrationNodeID = ""
	tc.volume.Status.CurrentImage = TestEngineImage
	engine.Spec.ReplicaAddressMap = engine.Spec.UpgradedReplicaAddressMap
	engine.Spec.UpgradedReplicaAddressMap = map[string]string{}
	for _, r := range tc.replicas {
		r.Spec.Active = r.Spec.Image == TestEngineImage
	}
	tc.copyCurrentToExpect()
	for name, r := range tc.expectReplicas {
		if r.Spec.Image == oldImage {
			delete(tc.expectReplicas, name)
		}
	}
	tc.volume.Status.CurrentMigrationNodeID = TestNode2
	migrationEngine := newEngineForVolume(tc.volume)
	migrationEngine.Spec.Active = false
	migrationEngine.Spec.NodeID = TestNode2
	tc.engines[migrationEngine.Name] = migrationEngine
	for _, r := range tc.expectReplicas {
		// It shares the data directory with a serving replica.
		deletingReplica := r.DeepCopy()
		deletingReplica.Name += "-deleting"
		deletingReplica.Spec.Active = false
		deletingReplica.Spec.DesireState = longhorn.InstanceStateStopped
		deletingReplica.Status = longhorn.ReplicaStatus{InstanceStatus: longhorn.InstanceStatus{CurrentState: longhorn.InstanceStateStopped}}
		deletingReplica.DeletionTimestamp = &metav1.Time{Time: time.Now()}
		tc.replicas[deletingReplica.Name] = deletingReplica
		break
	}
	testCases["old and deleting replicas are not set active by the migration rollback"] = tc

	s.runTestCases(c, testCases)
}

func (s *TestSuite) TestOpenVolumeDependentResourcesFailsNeverStartedReplicaOnDownNode(c *C) {
	testCases := []struct {
		name                    string
		nodeReady               longhorn.ConditionStatus
		desireState             longhorn.InstanceState
		currentState            longhorn.InstanceState
		starting                bool
		started                 bool
		lastHealthyAt           string
		expectFailed            bool
		expectDesiredState      longhorn.InstanceState
		expectReplicaMapUpdated bool
	}{
		{
			name:                    "status starting never-started replica",
			nodeReady:               longhorn.ConditionStatusFalse,
			desireState:             longhorn.InstanceStateStopped,
			currentState:            longhorn.InstanceStateStopped,
			starting:                true,
			expectFailed:            true,
			expectDesiredState:      longhorn.InstanceStateStopped,
			expectReplicaMapUpdated: true,
		},
		{
			name:                    "desired running never-started replica",
			nodeReady:               longhorn.ConditionStatusFalse,
			desireState:             longhorn.InstanceStateRunning,
			currentState:            longhorn.InstanceStateStopped,
			expectFailed:            true,
			expectDesiredState:      longhorn.InstanceStateStopped,
			expectReplicaMapUpdated: true,
		},
		{
			name:               "replica never requested to run",
			nodeReady:          longhorn.ConditionStatusFalse,
			desireState:        longhorn.InstanceStateStopped,
			currentState:       longhorn.InstanceStateStopped,
			expectDesiredState: longhorn.InstanceStateStopped,
		},
		{
			name:               "stopped replica previously observed running",
			nodeReady:          longhorn.ConditionStatusFalse,
			desireState:        longhorn.InstanceStateRunning,
			currentState:       longhorn.InstanceStateStopped,
			starting:           true,
			started:            true,
			expectDesiredState: longhorn.InstanceStateRunning,
		},
		{
			name:               "stopped previously healthy replica",
			nodeReady:          longhorn.ConditionStatusFalse,
			desireState:        longhorn.InstanceStateRunning,
			currentState:       longhorn.InstanceStateStopped,
			starting:           true,
			lastHealthyAt:      getTestNow(),
			expectDesiredState: longhorn.InstanceStateRunning,
		},
		{
			name:               "replica process still starting on down node",
			nodeReady:          longhorn.ConditionStatusFalse,
			desireState:        longhorn.InstanceStateRunning,
			currentState:       longhorn.InstanceStateStarting,
			starting:           true,
			expectDesiredState: longhorn.InstanceStateRunning,
		},
		{
			name:                    "never-started rebuilding replica on ready node",
			nodeReady:               longhorn.ConditionStatusTrue,
			desireState:             longhorn.InstanceStateRunning,
			currentState:            longhorn.InstanceStateStopped,
			starting:                true,
			expectDesiredState:      longhorn.InstanceStateRunning,
			expectReplicaMapUpdated: true,
		},
		{
			name:               "replica process still starting on ready node",
			nodeReady:          longhorn.ConditionStatusTrue,
			desireState:        longhorn.InstanceStateRunning,
			currentState:       longhorn.InstanceStateStarting,
			starting:           true,
			expectDesiredState: longhorn.InstanceStateRunning,
		},
	}

	for _, tc := range testCases {
		c.Logf("testing %v", tc.name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
		c.Assert(err, IsNil)

		nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
		err = nodeIndexer.Add(newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""))
		c.Assert(err, IsNil)
		nodeReason := ""
		if tc.nodeReady == longhorn.ConditionStatusFalse {
			nodeReason = string(longhorn.NodeConditionReasonKubernetesNodeNotReady)
		}
		err = nodeIndexer.Add(newNode(TestNode2, TestNamespace, true, tc.nodeReady, nodeReason))
		c.Assert(err, IsNil)

		volume := newVolume(TestVolumeName, 2)
		volume.Spec.NodeID = TestNode1
		volume.Status.CurrentNodeID = TestNode1
		volume.Status.CurrentImage = TestEngineImage
		volume.Status.State = longhorn.VolumeStateAttached

		engine := newEngineForVolume(volume)
		engine.Spec.NodeID = TestNode1
		engine.Spec.DesireState = longhorn.InstanceStateRunning

		replacementReplica := newReplicaForVolume(volume, engine, TestNode1, TestDiskID1)
		replacementReplica.Spec.DesireState = longhorn.InstanceStateRunning
		replacementReplica.Status.CurrentState = longhorn.InstanceStateRunning
		replacementReplica.Status.Started = true
		replacementReplica.Status.IP = TestIP1
		replacementReplica.Status.StorageIP = TestIP1
		replacementReplica.Status.Port = 10000

		candidate := newReplicaForVolume(volume, engine, TestNode2, TestDiskID1)
		candidate.Spec.DesireState = tc.desireState
		candidate.Spec.RebuildRetryCount = 1
		candidate.Spec.LastHealthyAt = tc.lastHealthyAt
		candidate.Status.CurrentState = tc.currentState
		candidate.Status.Starting = tc.starting
		candidate.Status.Started = tc.started

		replacementInstanceManager := newInstanceManager(
			TestInstanceManagerName+"-"+TestNode1, longhorn.InstanceManagerStateRunning,
			TestOwnerID1, TestNode1, TestIP1,
			map[string]longhorn.InstanceProcess{},
			map[string]longhorn.InstanceProcess{},
			map[string]longhorn.InstanceProcess{},
			longhorn.DataEngineTypeV1,
			TestInstanceManagerImage,
			false,
		)
		replacementReplica.Status.InstanceManagerName = replacementInstanceManager.Name

		candidateInstanceManager := newInstanceManager(
			TestInstanceManagerName+"-"+TestNode2, longhorn.InstanceManagerStateRunning,
			TestOwnerID1, TestNode2, TestIP2,
			map[string]longhorn.InstanceProcess{},
			map[string]longhorn.InstanceProcess{},
			map[string]longhorn.InstanceProcess{},
			longhorn.DataEngineTypeV1,
			TestInstanceManagerImage,
			false,
		)
		candidate.Status.InstanceManagerName = candidateInstanceManager.Name

		instanceManagerIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		err = instanceManagerIndexer.Add(replacementInstanceManager)
		c.Assert(err, IsNil)
		err = instanceManagerIndexer.Add(candidateInstanceManager)
		c.Assert(err, IsNil)

		replicas := map[string]*longhorn.Replica{
			replacementReplica.Name: replacementReplica,
			candidate.Name:          candidate,
		}

		err = vc.openVolumeDependentResources(volume, engine, replicas, nil, getLoggerForVolume(vc.logger, volume))
		c.Assert(err, IsNil)

		if tc.expectFailed {
			c.Assert(candidate.Spec.FailedAt, Equals, getTestNow())
			c.Assert(candidate.Spec.LastFailedAt, Equals, getTestNow())
		} else {
			c.Assert(candidate.Spec.FailedAt, Equals, "")
			c.Assert(candidate.Spec.LastFailedAt, Equals, "")
		}
		c.Assert(candidate.Spec.DesireState, Equals, tc.expectDesiredState)

		expectedReplicaAddressMap := map[string]string{}
		if tc.expectReplicaMapUpdated {
			expectedReplicaAddressMap[replacementReplica.Name] = imutil.GetURL(replacementReplica.Status.StorageIP, replacementReplica.Status.Port)
		}
		c.Assert(engine.Spec.ReplicaAddressMap, DeepEquals, expectedReplicaAddressMap)
	}
}

func (s *TestSuite) TestTooManySnapshotsThresholdBehavior(c *C) {
	// Ensure lister skip for unit tests
	datastore.SkipListerCheck = true

	makeSnapshotsMap := func(snapshotCount int, snapshotSizes []int64) (map[string]*longhorn.SnapshotInfo, int64) {
		snapshots := map[string]*longhorn.SnapshotInfo{
			"volume-head": &longhorn.SnapshotInfo{Name: "volume-head", Size: "0"},
		}

		totalSize := int64(0)
		for i := 0; i < snapshotCount; i++ {
			snapshotSize := int64(0)
			if i < len(snapshotSizes) {
				snapshotSize = snapshotSizes[i]
			}

			snapshotName := fmt.Sprintf("s%d", i)
			snapshots[snapshotName] = &longhorn.SnapshotInfo{
				Name: snapshotName,
				Size: strconv.FormatInt(snapshotSize, 10),
			}
			totalSize += snapshotSize
		}

		return snapshots, totalSize
	}

	tests := map[string]struct {
		snapshotCount          int
		snapshotSizes          []int64
		specThreshold          int // v.Spec.SnapshotMaxCount (hard limit, always positive)
		specSizeThreshold      int64
		globalWarningThreshold int // SettingNameSnapshotCountWarningThreshold value
		expectStatus           longhorn.ConditionStatus
		expectMessage          string
	}{
		"below threshold": {
			snapshotCount:          4,
			specThreshold:          10,
			globalWarningThreshold: 100,
			expectStatus:           longhorn.ConditionStatusFalse,
		},
		"equal threshold": {
			snapshotCount:          5,
			specThreshold:          5,
			globalWarningThreshold: 5,
			expectStatus:           longhorn.ConditionStatusTrue,
			expectMessage:          "Snapshots count is 5 at or over the warning threshold 5",
		},
		"above threshold": {
			snapshotCount:          6,
			specThreshold:          5,
			globalWarningThreshold: 5,
			expectStatus:           longhorn.ConditionStatusTrue,
			expectMessage:          "Snapshots count is 6 at or over the warning threshold 5",
		},
		"global threshold lower than hard limit": {
			snapshotCount:          50,
			specThreshold:          250,
			globalWarningThreshold: 50,
			expectStatus:           longhorn.ConditionStatusTrue,
			expectMessage:          "Snapshots count is 50 at or over the warning threshold 50",
		},
		"global threshold higher than hard limit": {
			snapshotCount:          50,
			specThreshold:          50,
			globalWarningThreshold: 100,
			expectStatus:           longhorn.ConditionStatusTrue,
			expectMessage:          "Snapshots count is 50 at or over the warning threshold 50",
		},
		"size below threshold": {
			snapshotCount:          2,
			snapshotSizes:          []int64{20, 30},
			specThreshold:          250,
			specSizeThreshold:      60,
			globalWarningThreshold: 100,
			expectStatus:           longhorn.ConditionStatusFalse,
		},
		"size equal threshold": {
			snapshotCount:          2,
			snapshotSizes:          []int64{20, 30},
			specThreshold:          250,
			specSizeThreshold:      50,
			globalWarningThreshold: 100,
			expectStatus:           longhorn.ConditionStatusTrue,
			expectMessage:          "Snapshots total size is 50 at or over the warning threshold 50",
		},
		"size above threshold": {
			snapshotCount:          3,
			snapshotSizes:          []int64{20, 20, 20},
			specThreshold:          250,
			specSizeThreshold:      50,
			globalWarningThreshold: 100,
			expectStatus:           longhorn.ConditionStatusTrue,
			expectMessage:          "Snapshots total size is 60 at or over the warning threshold 50",
		},
		"count and size exceed threshold": {
			snapshotCount:          6,
			snapshotSizes:          []int64{10, 10, 10, 10, 10, 10},
			specThreshold:          5,
			specSizeThreshold:      50,
			globalWarningThreshold: 5,
			expectStatus:           longhorn.ConditionStatusTrue,
			expectMessage:          "Snapshots count is 6 at or over the warning threshold 5; Snapshots total size is 60 at or over the warning threshold 50",
		},
	}

	for name, tt := range tests {
		tcase := generateVolumeTestCaseTemplate()
		tcase.volume.Spec.SnapshotMaxCount = tt.specThreshold
		tcase.volume.Spec.SnapshotMaxSize = tt.specSizeThreshold

		expectedActualSize := int64(0)
		for _, eng := range tcase.engines {
			eng.Status.Snapshots, expectedActualSize = makeSnapshotsMap(tt.snapshotCount, tt.snapshotSizes)
			break
		}

		tcase.copyCurrentToExpect()

		tcase.expectVolume.Spec.SnapshotMaxCount = tt.specThreshold
		for _, ee := range tcase.expectEngines {
			ee.Spec.SnapshotMaxCount = tt.specThreshold
		}
		for _, er := range tcase.expectReplicas {
			er.Spec.SnapshotMaxCount = tt.specThreshold
		}

		if tt.specSizeThreshold > 0 {
			tcase.expectVolume.Spec.SnapshotMaxSize = tt.specSizeThreshold
			for _, ee := range tcase.expectEngines {
				ee.Spec.SnapshotMaxSize = tt.specSizeThreshold
			}
			for _, er := range tcase.expectReplicas {
				er.Spec.SnapshotMaxSize = tt.specSizeThreshold
			}
		}

		// Always inject the warning threshold setting.
		tcase.snapshotGlobalSetting = initSettingsNameValue(
			string(types.SettingNameSnapshotCountWarningThreshold),
			strconv.Itoa(tt.globalWarningThreshold),
		)

		tcase.expectVolume.Status.State = longhorn.VolumeStateCreating
		tcase.expectVolume.Status.CurrentImage = tcase.volume.Spec.Image
		tcase.expectVolume.Status.ActualSize = expectedActualSize

		if tt.expectStatus == longhorn.ConditionStatusTrue {
			tcase.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(
				tcase.expectVolume.Status.Conditions,
				longhorn.VolumeConditionTypeTooManySnapshots, longhorn.ConditionStatusTrue,
				longhorn.VolumeConditionReasonTooManySnapshots,
				tt.expectMessage,
			)
		} else {
			tcase.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(
				tcase.expectVolume.Status.Conditions,
				longhorn.VolumeConditionTypeTooManySnapshots, longhorn.ConditionStatusFalse,
				"", "")
		}

		s.runTestCases(c, map[string]*VolumeTestCase{name: tcase})
	}
}

func (s *TestSuite) TestGetSnapshotCountThresholdFallback(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	// Inject a setting with a non-integer value to force a parse error.
	// Use the returned object from Create (which has the namespace populated) for the indexer,
	// matching the pattern in runTestCases.
	badSetting := initSettingsNameValue(string(types.SettingNameSnapshotCountWarningThreshold), "invalid")
	created, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), badSetting, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = sIndexer.Add(created)
	c.Assert(err, IsNil)

	const specMaxCount = 10
	v := &longhorn.Volume{}
	v.Spec.SnapshotMaxCount = specMaxCount

	log := logrus.NewEntry(logrus.StandardLogger())
	threshold := vc.getSnapshotCountThreshold(v, log)
	c.Assert(threshold, Equals, specMaxCount)
}

func (s *TestSuite) TestVolumeBackingImageSizeIncompatibleAfterDownload(c *C) {
	// We have to skip lister check for unit tests
	// Because the changes written through the API won't be reflected in the listers
	datastore.SkipListerCheck = true

	tc := generateVolumeTestCaseTemplate()
	tc.volume.Spec.BackingImage = TestBackingImage
	tc.backingImages = map[string]*longhorn.BackingImage{
		TestBackingImage: {
			ObjectMeta: metav1.ObjectMeta{
				Name:      TestBackingImage,
				Namespace: TestNamespace,
			},
			Spec: longhorn.BackingImageSpec{
				DataEngine: longhorn.DataEngineTypeV1,
			},
			Status: longhorn.BackingImageStatus{
				VirtualSize: TestVolumeSize + 1,
			},
		},
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.State = longhorn.VolumeStateCreating
	tc.expectVolume.Status.CurrentImage = tc.volume.Spec.Image
	tc.expectVolume.Status.Conditions = setVolumeConditionWithoutTimestamp(tc.expectVolume.Status.Conditions,
		longhorn.VolumeConditionTypeBackingImageIncompatible, longhorn.ConditionStatusTrue,
		longhorn.VolumeConditionReasonBackingImageVirtualSizeTooLarge,
		fmt.Sprintf("backing image virtual size %v is larger than volume size %v", tc.backingImages[TestBackingImage].Status.VirtualSize, tc.volume.Spec.Size))

	s.runTestCases(c, map[string]*VolumeTestCase{
		"backing image size incompatible after download": tc,
	})
}

func (s *TestSuite) TestReconcileVolumeSizeV2UpdatesCRSpecs(c *C) {
	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.Size = TestVolumeSize * 2
	v.Status.ExpansionRequired = true

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.VolumeSize = TestVolumeSize
	e.Status.CurrentSize = v.Spec.Size

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.VolumeSize = TestVolumeSize

	efName := types.GenerateEngineFrontendNameForVolume(v.Name, "")
	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name: efName,
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName: v.Name,
				VolumeSize: TestVolumeSize,
				DataEngine: longhorn.DataEngineTypeV2,
			},
			Active: true,
		},
		Status: longhorn.EngineFrontendStatus{
			CurrentSize: v.Spec.Size,
		},
	}

	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		eventRecorder:  record.NewFakeRecorder(100),
	}

	rs := map[string]*longhorn.Replica{r.Name: r}
	efs := map[string]*longhorn.EngineFrontend{efName: ef}

	err := vc.reconcileVolumeSize(v, e, rs, efs)
	c.Assert(err, IsNil)

	c.Assert(v.Status.ExpansionRequired, Equals, false)
	c.Assert(e.Spec.VolumeSize, Equals, v.Spec.Size)
	c.Assert(r.Spec.VolumeSize, Equals, v.Spec.Size)
	c.Assert(ef.Spec.VolumeSize, Equals, v.Spec.Size)
}

func (s *TestSuite) TestReconcileVolumeSizeV2UpdatesCRSpecsWhenExpansionInProgress(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.Size = TestVolumeSize * 2
	v.Status.ExpansionRequired = false

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.VolumeSize = TestVolumeSize
	e.Status.CurrentSize = TestVolumeSize

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.VolumeSize = TestVolumeSize

	efName := types.GenerateEngineFrontendNameForVolume(v.Name, "")
	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name: efName,
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName: v.Name,
				VolumeSize: TestVolumeSize,
				DataEngine: longhorn.DataEngineTypeV2,
			},
			Active: true,
		},
	}

	rs := map[string]*longhorn.Replica{r.Name: r}
	efs := map[string]*longhorn.EngineFrontend{efName: ef}

	err = vc.reconcileVolumeSize(v, e, rs, efs)
	c.Assert(err, IsNil)

	c.Assert(v.Status.ExpansionRequired, Equals, true)
	c.Assert(e.Spec.VolumeSize, Equals, v.Spec.Size)
	c.Assert(r.Spec.VolumeSize, Equals, v.Spec.Size)
	c.Assert(ef.Spec.VolumeSize, Equals, v.Spec.Size)
}

func (s *TestSuite) TestReconcileVolumeSizeV2KeepsExpansionRequiredWhenExpansionErrorExists(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.Size = TestVolumeSize * 2
	v.Status.ExpansionRequired = true

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.VolumeSize = TestVolumeSize
	e.Status.CurrentSize = v.Spec.Size
	e.Status.LastExpansionError = "frontend resize failed"

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.VolumeSize = TestVolumeSize

	efName := types.GenerateEngineFrontendNameForVolume(v.Name, "")
	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name: efName,
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName: v.Name,
				VolumeSize: TestVolumeSize,
				DataEngine: longhorn.DataEngineTypeV2,
			},
			Active: true,
		},
	}

	rs := map[string]*longhorn.Replica{r.Name: r}
	efs := map[string]*longhorn.EngineFrontend{efName: ef}

	err = vc.reconcileVolumeSize(v, e, rs, efs)
	c.Assert(err, IsNil)

	c.Assert(v.Status.ExpansionRequired, Equals, true)
	c.Assert(e.Spec.VolumeSize, Equals, v.Spec.Size)
	c.Assert(r.Spec.VolumeSize, Equals, v.Spec.Size)
	c.Assert(ef.Spec.VolumeSize, Equals, v.Spec.Size)
}

func (s *TestSuite) TestReconcileVolumeSizeV2ReassertsExpansionRequiredWhenEngineCurrentSizeLags(c *C) {
	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.Size = TestVolumeSize * 2
	v.Status.ExpansionRequired = false

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.VolumeSize = v.Spec.Size
	e.Status.CurrentSize = TestVolumeSize

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.VolumeSize = v.Spec.Size

	efName := types.GenerateEngineFrontendNameForVolume(v.Name, "")
	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name: efName,
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName: v.Name,
				VolumeSize: v.Spec.Size,
				DataEngine: longhorn.DataEngineTypeV2,
			},
			Active: true,
		},
		Status: longhorn.EngineFrontendStatus{
			CurrentSize: TestVolumeSize,
		},
	}

	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		eventRecorder:  record.NewFakeRecorder(100),
	}

	err := vc.reconcileVolumeSize(v, e, map[string]*longhorn.Replica{r.Name: r}, map[string]*longhorn.EngineFrontend{efName: ef})
	c.Assert(err, IsNil)
	c.Assert(v.Status.ExpansionRequired, Equals, true)
}

func (s *TestSuite) TestReconcileVolumeSizeV1ReassertsExpansionRequiredWhenEngineCurrentSizeLags(c *C) {
	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV1
	v.Spec.Size = TestVolumeSize * 2
	v.Status.ExpansionRequired = false

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV1
	e.Spec.VolumeSize = v.Spec.Size
	e.Status.CurrentSize = TestVolumeSize

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.VolumeSize = v.Spec.Size

	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		eventRecorder:  record.NewFakeRecorder(100),
	}

	err := vc.reconcileVolumeSize(v, e, map[string]*longhorn.Replica{r.Name: r}, nil)
	c.Assert(err, IsNil)
	c.Assert(v.Status.ExpansionRequired, Equals, true)
}

func (s *TestSuite) TestReconcileVolumeSizeV2DoesNotReassertExpansionRequiredWhenDetachedFrontendCurrentSizeIsZero(c *C) {
	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Status.ExpansionRequired = false

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.VolumeSize = v.Spec.Size
	e.Status.CurrentSize = v.Spec.Size

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.VolumeSize = v.Spec.Size

	efName := types.GenerateEngineFrontendNameForVolume(v.Name, "")
	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name: efName,
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName: v.Name,
				VolumeSize: v.Spec.Size,
				DataEngine: longhorn.DataEngineTypeV2,
			},
			Active: true,
		},
		Status: longhorn.EngineFrontendStatus{
			CurrentSize: 0,
		},
	}

	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		eventRecorder:  record.NewFakeRecorder(100),
	}

	err := vc.reconcileVolumeSize(v, e, map[string]*longhorn.Replica{r.Name: r}, map[string]*longhorn.EngineFrontend{efName: ef})
	c.Assert(err, IsNil)
	c.Assert(v.Status.ExpansionRequired, Equals, false)
}

func (s *TestSuite) TestReconcileVolumeSizeV2DoesNotReassertExpansionRequiredForFreshCreate(c *C) {
	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Status.ExpansionRequired = false

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.VolumeSize = v.Spec.Size
	e.Status.CurrentSize = 0

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.VolumeSize = v.Spec.Size

	efName := types.GenerateEngineFrontendNameForVolume(v.Name, "")
	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name: efName,
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName: v.Name,
				VolumeSize: v.Spec.Size,
				DataEngine: longhorn.DataEngineTypeV2,
			},
			Active: true,
		},
		Status: longhorn.EngineFrontendStatus{
			CurrentSize: 0,
		},
	}

	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		eventRecorder:  record.NewFakeRecorder(100),
	}

	err := vc.reconcileVolumeSize(v, e, map[string]*longhorn.Replica{r.Name: r}, map[string]*longhorn.EngineFrontend{efName: ef})
	c.Assert(err, IsNil)
	c.Assert(v.Status.ExpansionRequired, Equals, false)
}

func (s *TestSuite) TestPrepareReplicasAndEngineForMigrationV2UsesTargetNodeID(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	createdNode, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = nodeIndexer.Add(createdNode)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.MigrationNodeID = ""

	currentEngine := newEngineForVolume(v)
	currentEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	currentEngine.Status.CurrentState = longhorn.InstanceStateRunning

	replica := newReplicaForVolume(v, currentEngine, TestNode1, TestDiskID1)
	replica.Spec.DesireState = longhorn.InstanceStateRunning
	replica.Status.CurrentState = longhorn.InstanceStateRunning
	replica.Status.IP = randomIP()
	replica.Status.StorageIP = replica.Status.IP
	replica.Status.Port = randomPort()

	currentEngine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{replica.Name: longhorn.ReplicaModeRW}

	migrationEngine := newEngineForVolume(v)
	migrationEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	migrationEngine.Spec.Active = false
	migrationEngine.Spec.NodeID = TestNode1
	migrationEngine.Spec.DesireState = longhorn.InstanceStateStopped
	migrationEngine.Status.CurrentState = longhorn.InstanceStateStopped

	rs := map[string]*longhorn.Replica{replica.Name: replica}

	ready, revertRequired, err := vc.prepareReplicasAndEngineForTargetNode(v, TestNode1, currentEngine, migrationEngine, nil, rs)
	c.Assert(err, IsNil)
	c.Assert(ready, Equals, false)
	c.Assert(revertRequired, Equals, false)
	c.Assert(migrationEngine.Spec.NodeID, Equals, TestNode1)
	c.Assert(migrationEngine.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
	c.Assert(len(migrationEngine.Spec.ReplicaAddressMap), Equals, 1)
	c.Assert(replica.Spec.MigrationEngineName, Equals, migrationEngine.Name)
}

func (s *TestSuite) TestPrepareReplicasAndEngineForMigrationV2StopsEngineFrontendBeforeEngineRestart(c *C) {
	datastore.SkipListerCheck = true

	testCases := []struct {
		name                       string
		engineFrontendDesireState  longhorn.InstanceState
		engineFrontendCurrentState longhorn.InstanceState
		engineFrontendStarting     bool
		expectEngineRestart        bool
	}{
		{
			name:                       "running engine frontend is stopped first",
			engineFrontendDesireState:  longhorn.InstanceStateRunning,
			engineFrontendCurrentState: longhorn.InstanceStateRunning,
			expectEngineRestart:        false,
		},
		{
			name:                       "engine frontend that still desires to run is stopped first",
			engineFrontendDesireState:  longhorn.InstanceStateRunning,
			engineFrontendCurrentState: longhorn.InstanceStateStopped,
			expectEngineRestart:        false,
		},
		{
			name:                       "engine restart waits for the engine frontend to finish stopping",
			engineFrontendDesireState:  longhorn.InstanceStateStopped,
			engineFrontendCurrentState: longhorn.InstanceStateRunning,
			expectEngineRestart:        false,
		},
		{
			name:                       "engine restart waits for an in-flight engine frontend start",
			engineFrontendDesireState:  longhorn.InstanceStateStopped,
			engineFrontendCurrentState: longhorn.InstanceStateStopped,
			engineFrontendStarting:     true,
			expectEngineRestart:        false,
		},
		{
			name:                       "engine is restarted once the engine frontend is stopped",
			engineFrontendDesireState:  longhorn.InstanceStateStopped,
			engineFrontendCurrentState: longhorn.InstanceStateStopped,
			expectEngineRestart:        true,
		},
	}

	for _, tc := range testCases {
		c.Log(tc.name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
		c.Assert(err, IsNil)

		nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
		node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		createdNode, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = nodeIndexer.Add(createdNode)
		c.Assert(err, IsNil)

		v := newVolume(TestVolumeName, 1)
		v.Spec.DataEngine = longhorn.DataEngineTypeV2

		currentEngine := newEngineForVolume(v)
		currentEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
		currentEngine.Status.CurrentState = longhorn.InstanceStateRunning

		replica := newReplicaForVolume(v, currentEngine, TestNode1, TestDiskID1)
		replica.Spec.DesireState = longhorn.InstanceStateRunning
		replica.Status.CurrentState = longhorn.InstanceStateRunning
		replica.Status.IP = randomIP()
		replica.Status.StorageIP = replica.Status.IP
		replica.Status.Port = randomPort()

		currentEngine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{replica.Name: longhorn.ReplicaModeRW}

		// The running migration engine records a replica that is no longer
		// available, so it needs a restart.
		staleReplicaAddressMap := map[string]string{"stale-replica": "10.0.0.1:20001"}
		migrationEngine := newEngineForVolume(v)
		migrationEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
		migrationEngine.Spec.Active = false
		migrationEngine.Spec.NodeID = TestNode1
		migrationEngine.Spec.DesireState = longhorn.InstanceStateRunning
		migrationEngine.Spec.ReplicaAddressMap = staleReplicaAddressMap
		migrationEngine.Status.CurrentState = longhorn.InstanceStateRunning

		migrationEngineFrontend := newEngineFrontendForVolume(v, migrationEngine.Name, TestNode1, "")
		migrationEngineFrontend.Spec.DesireState = tc.engineFrontendDesireState
		migrationEngineFrontend.Status.CurrentState = tc.engineFrontendCurrentState
		migrationEngineFrontend.Status.Starting = tc.engineFrontendStarting

		rs := map[string]*longhorn.Replica{replica.Name: replica}

		ready, revertRequired, err := vc.prepareReplicasAndEngineForTargetNode(v, TestNode1, currentEngine, migrationEngine, migrationEngineFrontend, rs)
		c.Assert(err, IsNil)
		c.Assert(ready, Equals, false)
		c.Assert(revertRequired, Equals, false)

		c.Assert(migrationEngineFrontend.Spec.DesireState, Equals, longhorn.InstanceStateStopped)
		c.Assert(migrationEngineFrontend.Spec.NodeID, Equals, TestNode1)

		if tc.expectEngineRestart {
			c.Assert(migrationEngine.Spec.DesireState, Equals, longhorn.InstanceStateStopped)
			c.Assert(migrationEngine.Spec.NodeID, Equals, "")
			c.Assert(len(migrationEngine.Spec.ReplicaAddressMap), Equals, 0)
		} else {
			c.Assert(migrationEngine.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
			c.Assert(migrationEngine.Spec.NodeID, Equals, TestNode1)
			c.Assert(migrationEngine.Spec.ReplicaAddressMap, DeepEquals, staleReplicaAddressMap)
		}
	}
}

func (s *TestSuite) TestPrepareReplicasAndEngineForMigrationV2SupportsSplitFrontendAndEngineNodes(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	createdNode, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = nodeIndexer.Add(createdNode)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.NodeID = TestNode1
	v.Spec.EngineNodeID = TestNode2

	currentEngine := newEngineForVolume(v)
	currentEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	currentEngine.Spec.NodeID = TestNode1
	currentEngine.Status.CurrentState = longhorn.InstanceStateRunning

	replica := newReplicaForVolume(v, currentEngine, TestNode1, TestDiskID1)
	replica.Spec.DesireState = longhorn.InstanceStateRunning
	replica.Status.CurrentState = longhorn.InstanceStateRunning
	replica.Status.IP = randomIP()
	replica.Status.StorageIP = replica.Status.IP
	replica.Status.Port = randomPort()

	currentEngine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{replica.Name: longhorn.ReplicaModeRW}

	migrationEngine := newEngineForVolume(v)
	migrationEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	migrationEngine.Spec.Active = false
	migrationEngine.Spec.NodeID = TestNode2
	migrationEngine.Spec.DesireState = longhorn.InstanceStateStopped
	migrationEngine.Status.CurrentState = longhorn.InstanceStateStopped

	rs := map[string]*longhorn.Replica{replica.Name: replica}

	ready, revertRequired, err := vc.prepareReplicasAndEngineForTargetNode(v, TestNode2, currentEngine, migrationEngine, nil, rs)
	c.Assert(err, IsNil)
	c.Assert(ready, Equals, false)
	c.Assert(revertRequired, Equals, false)

	c.Assert(v.Spec.NodeID, Equals, TestNode1)
	c.Assert(v.Spec.EngineNodeID, Equals, TestNode2)
	c.Assert(migrationEngine.Spec.NodeID, Equals, TestNode2)
	c.Assert(migrationEngine.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
	c.Assert(len(migrationEngine.Spec.ReplicaAddressMap), Equals, 1)
	c.Assert(replica.Spec.MigrationEngineName, Equals, migrationEngine.Name)
}

func (s *TestSuite) TestAreVolumeDependentResourcesOpenedV2RequiresEngineFrontendEndpoint(c *C) {
	vc := &VolumeController{}

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.NodeID = TestNode1
	v.Status.CurrentImage = TestEngineImage

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Status.CurrentState = longhorn.InstanceStateRunning

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Status.CurrentState = longhorn.InstanceStateRunning

	ef := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	ef.Status.CurrentState = longhorn.InstanceStateRunning

	rs := map[string]*longhorn.Replica{r.Name: r}
	efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}

	c.Assert(vc.areVolumeDependentResourcesOpened(v, e, rs, efs), Equals, false)

	efWithEndpoint := ef.DeepCopy()
	efWithEndpoint.Status.Endpoint = "/dev/longhorn/" + v.Name
	efs[efWithEndpoint.Name] = efWithEndpoint

	c.Assert(vc.areVolumeDependentResourcesOpened(v, e, rs, efs), Equals, true)
}

func (s *TestSuite) TestVerifyVolumeDependentResourcesClosedV2RequiresAllEngineFrontendsStopped(c *C) {
	vc := &VolumeController{}

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Status.CurrentState = longhorn.InstanceStateStopped

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Status.CurrentState = longhorn.InstanceStateStopped

	currentEF := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	currentEF.Status.CurrentState = longhorn.InstanceStateStopped

	extraEF := newEngineFrontendForVolume(v, e.Name, TestNode2, currentEF.Name)
	extraEF.Status.CurrentState = longhorn.InstanceStateRunning

	c.Assert(vc.verifyVolumeDependentResourcesClosed(v, e, map[string]*longhorn.Replica{r.Name: r}, map[string]*longhorn.EngineFrontend{
		currentEF.Name: currentEF,
		extraEF.Name:   extraEF,
	}), Equals, false)

	extraEF.Status.CurrentState = longhorn.InstanceStateStopped

	c.Assert(vc.verifyVolumeDependentResourcesClosed(v, e, map[string]*longhorn.Replica{r.Name: r}, map[string]*longhorn.EngineFrontend{
		currentEF.Name: currentEF,
		extraEF.Name:   extraEF,
	}), Equals, true)
}

func (s *TestSuite) TestVerifyVolumeDependentResourcesClosedV2BlocksDeletingRunningEngineFrontends(c *C) {
	vc := &VolumeController{}

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Status.CurrentState = longhorn.InstanceStateStopped

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Status.CurrentState = longhorn.InstanceStateStopped

	currentEF := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	currentEF.Status.CurrentState = longhorn.InstanceStateStopped

	// A deleting-but-running EF still has an active initiator/device.
	// Verify must block detach until it is stopped.
	deletingEF := newEngineFrontendForVolume(v, e.Name, TestNode2, currentEF.Name)
	deletingEF.Status.CurrentState = longhorn.InstanceStateRunning
	now := metav1.Now()
	deletingEF.DeletionTimestamp = &now

	c.Assert(vc.verifyVolumeDependentResourcesClosed(v, e, map[string]*longhorn.Replica{r.Name: r}, map[string]*longhorn.EngineFrontend{
		currentEF.Name:  currentEF,
		deletingEF.Name: deletingEF,
	}), Equals, false)

	// Once the deleting EF is stopped, verify should pass.
	deletingEF.Status.CurrentState = longhorn.InstanceStateStopped

	c.Assert(vc.verifyVolumeDependentResourcesClosed(v, e, map[string]*longhorn.Replica{r.Name: r}, map[string]*longhorn.EngineFrontend{
		currentEF.Name:  currentEF,
		deletingEF.Name: deletingEF,
	}), Equals, true)
}

func (s *TestSuite) TestAreVolumeDependentResourcesOpenedV2AllowsEmptyEndpointWhenFrontendDisabled(c *C) {
	vc := &VolumeController{}

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.NodeID = TestNode1
	v.Spec.DisableFrontend = true
	v.Status.CurrentImage = TestEngineImage
	v.Status.FrontendDisabled = true

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Status.CurrentState = longhorn.InstanceStateRunning

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Status.CurrentState = longhorn.InstanceStateRunning

	ef := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	ef.Spec.DisableFrontend = true
	ef.Status.CurrentState = longhorn.InstanceStateRunning

	rs := map[string]*longhorn.Replica{r.Name: r}
	efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}

	c.Assert(vc.areVolumeDependentResourcesOpened(v, e, rs, efs), Equals, true)
}

func (s *TestSuite) TestCleanupReplicasSkipsExtraHealthyCleanupWhenAttachedResourcesNotOpened(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.DataLocality = longhorn.DataLocalityBestEffort
	v.Spec.NodeID = TestNode1
	v.Status.State = longhorn.VolumeStateAttached
	v.Status.CurrentNodeID = TestNode1
	v.Status.CurrentImage = TestEngineImage

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.NodeID = TestNode1
	e.Status.CurrentState = longhorn.InstanceStateRunning

	localReplica := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	localReplica.Spec.Active = true
	localReplica.Spec.HealthyAt = getTestNow()
	localReplica.Status.CurrentState = longhorn.InstanceStateRunning

	remoteReplica := newReplicaForVolume(v, e, TestNode2, TestDiskID2)
	remoteReplica.Spec.Active = true
	remoteReplica.Spec.HealthyAt = getTestNow()
	remoteReplica.Status.CurrentState = longhorn.InstanceStateRunning

	ef := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	ef.Status.CurrentState = longhorn.InstanceStateRunning
	// Empty endpoint means the attached volume is not fully opened yet.
	ef.Status.Endpoint = ""

	rs := map[string]*longhorn.Replica{
		localReplica.Name:  localReplica,
		remoteReplica.Name: remoteReplica,
	}
	efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}

	err = vc.cleanupReplicas(v, map[string]*longhorn.Engine{e.Name: e}, rs, efs)
	c.Assert(err, IsNil)
	c.Assert(rs, HasLen, 2)
	c.Assert(rs[remoteReplica.Name], NotNil)
}

func (s *TestSuite) TestCleanupReplicasDoesNotSkipExtraHealthyCleanupForV1WhenAttachedResourcesNotOpened(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)
	rIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV1
	v.Spec.DataLocality = longhorn.DataLocalityBestEffort
	v.Spec.NodeID = TestNode1
	v.Status.State = longhorn.VolumeStateAttached
	v.Status.CurrentNodeID = TestNode1
	v.Status.CurrentImage = TestEngineImage

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV1
	e.Spec.NodeID = TestNode1
	e.Status.CurrentState = longhorn.InstanceStateRunning

	localReplica := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	localReplica.Spec.Active = true
	localReplica.Spec.HealthyAt = getTestNow()
	localReplica.Status.CurrentState = longhorn.InstanceStateRunning

	remoteReplica := newReplicaForVolume(v, e, TestNode2, TestDiskID2)
	remoteReplica.Spec.Active = true
	remoteReplica.Spec.HealthyAt = getTestNow()
	remoteReplica.Status.CurrentState = longhorn.InstanceStateRunning

	rs := map[string]*longhorn.Replica{
		localReplica.Name:  localReplica,
		remoteReplica.Name: remoteReplica,
	}

	for _, replica := range []*longhorn.Replica{localReplica, remoteReplica} {
		createdReplica, err := lhClient.LonghornV1beta2().Replicas(TestNamespace).Create(context.TODO(), replica, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = rIndexer.Add(createdReplica)
		c.Assert(err, IsNil)
	}

	err = vc.cleanupReplicas(v, map[string]*longhorn.Engine{e.Name: e}, rs, nil)
	c.Assert(err, IsNil)
	c.Assert(rs, HasLen, 1)
	c.Assert(rs[localReplica.Name], NotNil)
	c.Assert(rs[remoteReplica.Name], IsNil)
}

// setupSwitchoverTestInfra creates a VolumeController and the required
// datastore objects (nodes) for processEngineSwitchover tests.
// It returns the controller and a pre-built set of volume/engine/replica/EF
// objects that place the switchover at the post-prepareReplicas stage:
// migration engine is Running, replicas are ready, and EF.Spec already
// points to the migration target.
func setupSwitchoverTestInfra(c *C) (
	vc *VolumeController,
	lhClient *lhfake.Clientset,
	engineIndexer cache.Indexer,
	v *longhorn.Volume,
	currentEngine, migrationEngine *longhorn.Engine,
	replica *longhorn.Replica,
	ef *longhorn.EngineFrontend,
) {
	vc, lhClient, engineIndexer, v, currentEngine, migrationEngine, replica, ef, _ = setupSwitchoverTestInfraWithInformers(c)
	return
}

func setupSwitchoverTestInfraWithInformers(c *C) (
	vc *VolumeController,
	lhClient *lhfake.Clientset,
	engineIndexer cache.Indexer,
	v *longhorn.Volume,
	currentEngine, migrationEngine *longhorn.Engine,
	replica *longhorn.Replica,
	ef *longhorn.EngineFrontend,
	informerFactories *util.InformerFactories,
) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()
	lhClient = lhfake.NewSimpleClientset() // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset()
	informerFactories = util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	engineIndexer = informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	// Register nodes so IsReplicaUnavailable / IsNodeDownOrDeleted work.
	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	for _, nodeID := range []string{TestNode1, TestNode2} {
		node := newNode(nodeID, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		created, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = nodeIndexer.Add(created)
		c.Assert(err, IsNil)
	}

	v = newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.NodeID = TestNode1
	v.Spec.EngineNodeID = TestNode2
	v.Status.CurrentNodeID = TestNode1
	v.Status.CurrentEngineNodeID = TestNode1
	v.Status.Robustness = longhorn.VolumeRobustnessHealthy

	// Current (old) engine - running on node1
	currentEngine = newEngineForVolume(v)
	currentEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	currentEngine.Spec.Active = true
	currentEngine.Spec.NodeID = TestNode1
	currentEngine.Spec.DesireState = longhorn.InstanceStateRunning
	currentEngine.Status.CurrentState = longhorn.InstanceStateRunning
	currentEngine.Status.IP = "10.0.0.1"
	currentEngine.Status.StorageIP = "10.1.0.1"
	currentEngine.Status.Port = 8501

	// Migration engine - running on node2
	migrationEngine = newEngineForVolume(v)
	migrationEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	migrationEngine.Spec.Active = false
	migrationEngine.Spec.NodeID = TestNode2
	migrationEngine.Spec.DesireState = longhorn.InstanceStateRunning
	migrationEngine.Status.CurrentState = longhorn.InstanceStateRunning
	migrationEngine.Status.IP = "10.0.0.2"
	migrationEngine.Status.StorageIP = "10.1.0.2"
	migrationEngine.Status.Port = 8502

	// Replica - assigned to the current engine, and also used for migration.
	replica = newReplicaForVolume(v, currentEngine, TestNode1, TestDiskID1)
	replica.Spec.DesireState = longhorn.InstanceStateRunning
	replica.Status.CurrentState = longhorn.InstanceStateRunning
	replica.Status.IP = "10.0.0.10"
	replica.Status.StorageIP = replica.Status.IP
	replica.Status.Port = randomPort()
	replica.Spec.MigrationEngineName = migrationEngine.Name

	currentEngine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		replica.Name: longhorn.ReplicaModeRW,
	}
	migrationEngine.Spec.ReplicaAddressMap = map[string]string{
		replica.Name: imutil.GetURL(replica.Status.StorageIP, replica.Status.Port),
	}

	// EF - Spec already points to migration engine target (from a prior cycle).
	ef = newEngineFrontendForVolume(v, currentEngine.Name, TestNode1, "")
	ef.Spec.TargetIP = migrationEngine.Status.StorageIP
	ef.Spec.TargetPort = migrationEngine.Status.Port
	ef.Spec.EngineName = migrationEngine.Name

	return
}

// TestProcessEngineSwitchoverKeepsOldEngineRunningUntilTargetStatusMoves verifies that
// the old engine is kept running until the EngineFrontend status reports the
// migration target as active.
func (s *TestSuite) TestProcessEngineSwitchoverKeepsOldEngineRunningUntilTargetStatusMoves(c *C) {
	vc, _, _, v, currentEngine, migrationEngine, replica, ef := setupSwitchoverTestInfra(c)

	// EngineFrontend spec already points at the migration target, but status
	// still shows the old target because the direct multipath/ANA switchover
	// has not completed yet.
	ef.Status.CurrentState = longhorn.InstanceStateRunning
	ef.Status.TargetIP = currentEngine.Status.StorageIP
	ef.Status.TargetPort = currentEngine.Status.Port

	es := map[string]*longhorn.Engine{
		currentEngine.Name:   currentEngine,
		migrationEngine.Name: migrationEngine,
	}
	rs := map[string]*longhorn.Replica{replica.Name: replica}
	efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}

	err := vc.processEngineSwitchover(v, es, rs, efs)
	c.Assert(err, IsNil)

	// The old engine must still be running - not stopped.
	c.Assert(currentEngine.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
}

// TestProcessEngineSwitchoverRequestsOldEngineDeletionAfterSwitchoverComplete
// verifies that the old engine deletion is requested only after the
// EngineFrontend status confirms the migration target is active.
func (s *TestSuite) TestProcessEngineSwitchoverRequestsOldEngineDeletionAfterSwitchoverComplete(c *C) {
	vc, lhClient, _, v, currentEngine, migrationEngine, replica, ef := setupSwitchoverTestInfra(c)

	// EF switchover is complete: both Spec and Status show the new target.
	ef.Status.CurrentState = longhorn.InstanceStateRunning
	ef.Status.TargetIP = migrationEngine.Status.StorageIP
	ef.Status.TargetPort = migrationEngine.Status.Port

	createdCurrentEngine, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), currentEngine, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	currentEngine = createdCurrentEngine

	es := map[string]*longhorn.Engine{
		currentEngine.Name:   currentEngine,
		migrationEngine.Name: migrationEngine,
	}
	rs := map[string]*longhorn.Replica{replica.Name: replica}
	efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}

	err = vc.processEngineSwitchover(v, es, rs, efs)
	c.Assert(err, IsNil)

	// The old engine is removed from the local map after its deletion is requested.
	c.Assert(es[currentEngine.Name], IsNil)

	// The migration engine is now the active engine.
	c.Assert(migrationEngine.Spec.Active, Equals, true)

	// Volume's CurrentEngineNodeID should be updated.
	c.Assert(v.Status.CurrentEngineNodeID, Equals, TestNode2)

	// Replica should be reassigned to the migration engine.
	c.Assert(replica.Spec.EngineName, Equals, migrationEngine.Name)
	c.Assert(replica.Spec.MigrationEngineName, Equals, "")
}

// TestProcessEngineSwitchoverDoesNotPromoteMigrationEngineWhenOldEngineDeleteFails
// verifies that an old engine delete failure leaves the migration state unchanged.
// This prevents a persisted state with two active engines from blocking later cleanup.
func (s *TestSuite) TestProcessEngineSwitchoverDoesNotPromoteMigrationEngineWhenOldEngineDeleteFails(c *C) {
	vc, lhClient, _, v, currentEngine, migrationEngine, replica, ef := setupSwitchoverTestInfra(c)

	ef.Status.CurrentState = longhorn.InstanceStateRunning
	ef.Status.TargetIP = migrationEngine.Status.StorageIP
	ef.Status.TargetPort = migrationEngine.Status.Port

	lhClient.PrependReactor("delete", "engines", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("transient delete failure")
	})

	es := map[string]*longhorn.Engine{
		currentEngine.Name:   currentEngine,
		migrationEngine.Name: migrationEngine,
	}
	rs := map[string]*longhorn.Replica{replica.Name: replica}
	efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}

	err := vc.processEngineSwitchover(v, es, rs, efs)
	c.Assert(err, NotNil)

	c.Assert(currentEngine.Spec.Active, Equals, true)
	c.Assert(currentEngine.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
	c.Assert(migrationEngine.Spec.Active, Equals, false)
	c.Assert(replica.Spec.EngineName, Equals, currentEngine.Name)
	c.Assert(replica.Spec.MigrationEngineName, Equals, migrationEngine.Name)
	c.Assert(v.Status.CurrentEngineNodeID, Equals, TestNode1)
}

func (s *TestSuite) TestProcessEngineSwitchoverRecoversAfterPromotionConflict(c *C) {
	for _, oldEngineDeleted := range []bool{false, true} {
		vc, lhClient, engineIndexer, v, currentEngine, migrationEngine, replica, ef := setupSwitchoverTestInfra(c)
		ef.Status.CurrentState = longhorn.InstanceStateRunning
		ef.Status.TargetIP = migrationEngine.Status.StorageIP
		ef.Status.TargetPort = migrationEngine.Status.Port
		persistedVolume := v.DeepCopy()
		for _, engine := range []*longhorn.Engine{currentEngine, migrationEngine} {
			_, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), engine, metav1.CreateOptions{})
			c.Assert(err, IsNil)
		}
		failPromotion := true
		lhClient.PrependReactor("update", "engines", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if !failPromotion {
				return false, nil, nil
			}
			return true, nil, apierrors.NewConflict(longhorn.Resource("engines"), migrationEngine.Name, fmt.Errorf("engine status changed"))
		})
		es := map[string]*longhorn.Engine{currentEngine.Name: currentEngine, migrationEngine.Name: migrationEngine}
		rs := map[string]*longhorn.Replica{replica.Name: replica}
		efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}
		err := vc.processEngineSwitchover(v, es, rs, efs)
		c.Assert(err, IsNil)
		c.Assert(es[currentEngine.Name], IsNil)

		// Simulate the deferred engine update conflicting after replica ownership
		// has changed. The volume status update is then skipped.
		_, err = vc.ds.UpdateEngine(migrationEngine)
		c.Assert(apierrors.IsConflict(err), Equals, true)
		persistedMigrationEngine, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Get(context.TODO(), migrationEngine.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(persistedMigrationEngine.Spec.Active, Equals, false)
		c.Assert(persistedVolume.Status.CurrentEngineNodeID, Equals, TestNode1)
		c.Assert(engineIndexer.Add(persistedMigrationEngine), IsNil)
		if !oldEngineDeleted {
			// The fake client deletes immediately; model the informer retaining
			// the old engine while its finalizer runs.
			deletionTime := metav1.Now()
			currentEngine.DeletionTimestamp = &deletionTime
			c.Assert(engineIndexer.Add(currentEngine), IsNil)
		}

		// A retry works on fresh copies and must reuse the existing target,
		// whether the old engine is still deleting or has disappeared.
		es, err = vc.ds.ListVolumeEngines(v.Name)
		c.Assert(err, IsNil)
		engineCount := len(es)
		lhClient.ClearActions()
		err = vc.processEngineSwitchover(persistedVolume, es, rs, efs)
		c.Assert(err, IsNil)
		c.Assert(lhClient.Actions(), HasLen, 0)
		c.Assert(es, HasLen, engineCount)
		c.Assert(es[migrationEngine.Name].Spec.Active, Equals, true)
		c.Assert(persistedVolume.Status.CurrentEngineNodeID, Equals, TestNode2)
		c.Assert(replica.Spec.EngineName, Equals, migrationEngine.Name)
		c.Assert(replica.Spec.MigrationEngineName, Equals, "")
		c.Assert(persistedMigrationEngine.Spec.Active, Equals, false)

		failPromotion = false
		_, err = vc.ds.UpdateEngine(es[migrationEngine.Name])
		c.Assert(err, IsNil)
		promotedEngine, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Get(context.TODO(), migrationEngine.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(promotedEngine.Spec.Active, Equals, true)
	}
}

func (s *TestSuite) TestProcessEngineSwitchoverIgnoresDeletingActiveEngine(c *C) {
	vc, lhClient, _, v, currentEngine, migrationEngine, replica, ef := setupSwitchoverTestInfra(c)

	// The old engine remains visible while its finalizer runs, and the new
	// engine has been promoted before the volume status update is observed.
	now := metav1.Now()
	currentEngine.DeletionTimestamp = &now
	migrationEngine.Spec.Active = true
	replica.Spec.EngineName = migrationEngine.Name
	replica.Spec.MigrationEngineName = ""

	es := map[string]*longhorn.Engine{
		currentEngine.Name:   currentEngine,
		migrationEngine.Name: migrationEngine,
	}
	rs := map[string]*longhorn.Replica{replica.Name: replica}
	efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}
	lhClient.ClearActions()

	// Repeat to exercise different map iteration orders while deletion is pending.
	for i := 0; i < 100; i++ {
		v.Status.CurrentEngineNodeID = TestNode1
		err := vc.processEngineSwitchover(v, es, rs, efs)
		c.Assert(err, IsNil)
		c.Assert(v.Status.CurrentEngineNodeID, Equals, TestNode2)
		c.Assert(v.Status.SwitchoverState, Equals, longhorn.VolumeSwitchoverStateFinalizing)
		c.Assert(es, HasLen, 2)
		c.Assert(replica.Spec.EngineName, Equals, migrationEngine.Name)
		c.Assert(replica.Spec.MigrationEngineName, Equals, "")
		c.Assert(lhClient.Actions(), HasLen, 0)
	}
}

// TestProcessEngineSwitchoverCleanupUsesActiveEngine verifies that once
// switchover is already completed, the cleanup branch uses the Active flag to
// choose the current engine even if multiple engines temporarily share the same
// node. This covers reverse-switchover recovery where a remount/reattach can
// leave both engines on the target node.
func (s *TestSuite) TestProcessEngineSwitchoverCleanupUsesActiveEngine(c *C) {
	vc, lhClient, engineIndexer, v, currentEngine, migrationEngine, replica, ef := setupSwitchoverTestInfra(c)

	// Switchover is already complete from the volume's perspective.
	v.Spec.EngineNodeID = TestNode2
	v.Status.CurrentEngineNodeID = TestNode2
	v.Spec.NodeID = TestNode1
	v.Status.CurrentNodeID = TestNode1

	// Only the new current engine is Active.
	currentEngine.Spec.Active = false
	currentEngine.Spec.NodeID = TestNode2
	currentEngine.Spec.DesireState = longhorn.InstanceStateRunning

	migrationEngine.Spec.Active = true
	migrationEngine.Spec.NodeID = TestNode2
	migrationEngine.Spec.DesireState = longhorn.InstanceStateRunning

	// The cleanup branch does not consult EF state, but keep the object valid.
	ef.Spec.TargetIP = migrationEngine.Status.StorageIP
	ef.Spec.TargetPort = migrationEngine.Status.Port
	ef.Spec.EngineName = migrationEngine.Name
	ef.Status.CurrentState = longhorn.InstanceStateRunning
	ef.Status.TargetIP = migrationEngine.Status.StorageIP
	ef.Status.TargetPort = migrationEngine.Status.Port

	// Persist the engine objects in the fake datastore so cleanup can update and
	// delete the inactive extra engine.
	createdCurrentEngine, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), currentEngine, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = engineIndexer.Add(createdCurrentEngine)
	c.Assert(err, IsNil)
	currentEngine = createdCurrentEngine

	createdMigrationEngine, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), migrationEngine, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = engineIndexer.Add(createdMigrationEngine)
	c.Assert(err, IsNil)
	migrationEngine = createdMigrationEngine

	es := map[string]*longhorn.Engine{
		currentEngine.Name:   currentEngine,
		migrationEngine.Name: migrationEngine,
	}
	rs := map[string]*longhorn.Replica{replica.Name: replica}
	efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}

	err = vc.processEngineSwitchover(v, es, rs, efs)
	c.Assert(err, IsNil)

	// The inactive extra engine should be cleaned up instead of being treated as
	// a second current engine just because it shares the same NodeID.
	c.Assert(len(es), Equals, 1)
	c.Assert(es[migrationEngine.Name], NotNil)
	c.Assert(es[currentEngine.Name], IsNil)
	c.Assert(migrationEngine.Spec.Active, Equals, true)
	c.Assert(replica.Spec.EngineName, Equals, migrationEngine.Name)
	c.Assert(replica.Spec.MigrationEngineName, Equals, "")
}

func (s *TestSuite) TestEvictReplicasSkipsReplenishmentForV2StrictLocalVolume(c *C) {
	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		eventRecorder:  record.NewFakeRecorder(10),
		backoff:        flowcontrol.NewBackOff(time.Minute, time.Minute*3),
		nowHandler:     getTestNow,
	}

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.DataLocality = longhorn.DataLocalityStrictLocal

	e := newEngineForVolume(v)
	replica := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	replica.Spec.EvictionRequested = true
	replica.Spec.HealthyAt = TestTimeNow
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		replica.Name: longhorn.ReplicaModeRW,
	}

	rs := map[string]*longhorn.Replica{
		replica.Name: replica,
	}

	err := vc.EvictReplicas(v, e, rs, 1)
	c.Assert(err, IsNil)
	c.Assert(len(rs), Equals, 1)
	c.Assert(rs[replica.Name], Equals, replica)
}

// HardNodeAffinity pins the replica to its node, not to its disk, so a disk eviction must still get a replacement.
func (s *TestSuite) TestEvictReplicasReplenishesForV1StrictLocalDiskEviction(c *C) {
	const testDiskPath2 = TestDefaultDataPath + "-2"

	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = false
	}()

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	eIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
	rIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
	nIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	eiIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineImages().Informer().GetIndexer()
	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	knIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	for name, value := range map[types.SettingName]string{
		types.SettingNameDefaultEngineImage:          TestEngineImage,
		types.SettingNameDefaultInstanceManagerImage: TestInstanceManagerImage,
	} {
		setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(),
			initSettingsNameValue(string(name), value), metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(setting)
		c.Assert(err, IsNil)
	}

	daemon := newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, nil)
	daemon, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), daemon, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = pIndexer.Add(daemon)
	c.Assert(err, IsNil)

	engineImage := newEngineImage(TestEngineImage, longhorn.EngineImageStateDeployed)
	engineImage.Status.NodeDeploymentMap[TestNode1] = true
	engineImage, err = lhClient.LonghornV1beta2().EngineImages(TestNamespace).Create(context.TODO(), engineImage, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = eiIndexer.Add(engineImage)
	c.Assert(err, IsNil)

	im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning,
		TestOwnerID1, TestNode1, TestIP1,
		map[string]longhorn.InstanceProcess{},
		map[string]longhorn.InstanceProcess{},
		map[string]longhorn.InstanceProcess{},
		longhorn.DataEngineTypeV1,
		TestInstanceManagerImage,
		false,
	)
	im, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV1
	v.Spec.DataLocality = longhorn.DataLocalityStrictLocal
	v.Spec.NodeID = TestNode1
	v.Status.CurrentNodeID = TestNode1
	v.Status.CurrentImage = TestEngineImage
	v.Status.State = longhorn.VolumeStateAttached
	v, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), v, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = vIndexer.Add(v)
	c.Assert(err, IsNil)

	e := newEngineForVolume(v)
	e.Spec.NodeID = TestNode1
	e, err = lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), e, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	replica := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	replica.Spec.HardNodeAffinity = TestNode1
	replica.Spec.HealthyAt = TestTimeNow
	replica.Spec.EvictionRequested = true
	replica, err = lhClient.LonghornV1beta2().Replicas(TestNamespace).Create(context.TODO(), replica, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = rIndexer.Add(replica)
	c.Assert(err, IsNil)

	e.Spec.ReplicaAddressMap = map[string]string{replica.Name: TestIP1}
	e.Status.CurrentReplicaAddressMap = map[string]string{replica.Name: TestIP1}
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{replica.Name: longhorn.ReplicaModeRW}
	err = eIndexer.Add(e)
	c.Assert(err, IsNil)

	// Node 1 has a second, empty disk the replica can move to.
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	disk1Spec := node.Spec.Disks[TestDiskID1]
	disk1Spec.EvictionRequested = true
	node.Spec.Disks[TestDiskID1] = disk1Spec
	node.Status.DiskStatus[TestDiskID1].StorageScheduled = TestVolumeSize
	node.Status.DiskStatus[TestDiskID1].ScheduledReplica = map[string]int64{replica.Name: TestVolumeSize}
	node.Spec.Disks[TestDiskID2] = longhorn.DiskSpec{
		Type:            longhorn.DiskTypeFilesystem,
		Path:            testDiskPath2,
		DiskDriver:      longhorn.DiskDriverNone,
		AllowScheduling: true,
	}
	disk2Status := *node.Status.DiskStatus[TestDiskID1]
	disk2Status.StorageScheduled = 0
	disk2Status.ScheduledReplica = nil
	disk2Status.DiskUUID = TestDiskID2
	disk2Status.DiskPath = testDiskPath2
	node.Status.DiskStatus[TestDiskID2] = &disk2Status
	node, err = lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = nIndexer.Add(node)
	c.Assert(err, IsNil)

	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
		corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = knIndexer.Add(kubeNode)
	c.Assert(err, IsNil)

	rs := map[string]*longhorn.Replica{replica.Name: replica}

	err = vc.EvictReplicas(v, e, rs, 1)
	c.Assert(err, IsNil)
	c.Assert(len(rs), Equals, 2, Commentf("no replacement replica was created for the evicting replica"))

	var newReplica *longhorn.Replica
	for name, r := range rs {
		if name != replica.Name {
			newReplica = r
		}
	}
	c.Assert(newReplica, NotNil)

	// ReconcileVolumeState sets this before scheduling a strict-local replica.
	newReplica.Spec.HardNodeAffinity = v.Spec.NodeID
	scheduledReplica, errs := vc.scheduler.ScheduleReplica(newReplica, rs, v)
	c.Assert(scheduledReplica, NotNil, Commentf("failed to schedule replacement replica: %v", errs))
	c.Assert(scheduledReplica.Spec.NodeID, Equals, TestNode1)
	c.Assert(scheduledReplica.Spec.DiskID, Equals, TestDiskID2)
}

func (s *TestSuite) TestCleanupFailedToScheduleReplicasRemovesStrictLocalStray(c *C) {
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = false
	}()

	testCases := map[string]struct {
		hasHealthyReplica bool
		expectStrayKept   bool
	}{
		"healthy replica exists": {
			hasHealthyReplica: true,
			expectStrayKept:   false,
		},
		"no healthy replica": {
			hasHealthyReplica: false,
			expectStrayKept:   true,
		},
	}

	for name, tc := range testCases {
		v := newVolume(TestVolumeName, 1)
		v.Spec.DataEngine = longhorn.DataEngineTypeV1
		v.Spec.DataLocality = longhorn.DataLocalityStrictLocal
		v.Spec.NodeID = TestNode1
		v.Status.CurrentNodeID = TestNode1

		e := newEngineForVolume(v)

		localReplica := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
		localReplica.Namespace = TestNamespace
		localReplica.Spec.HardNodeAffinity = TestNode1
		if tc.hasHealthyReplica {
			localReplica.Spec.HealthyAt = TestTimeNow
		} else {
			setReplicaFailedAt(localReplica, TestTimeNow)
		}

		strayReplica := newReplicaForVolume(v, e, "", "")
		strayReplica.Namespace = TestNamespace
		strayReplica.Spec.HardNodeAffinity = TestNode1

		lhClient := lhfake.NewSimpleClientset(localReplica, strayReplica) // nolint: staticcheck
		kubeClient := fake.NewSimpleClientset()                           // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset()        // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		vc := &VolumeController{
			baseController: newBaseController("test-volume", logrus.StandardLogger()),
			ds:             datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories),
			eventRecorder:  record.NewFakeRecorder(10),
			nowHandler:     getTestNow,
		}

		rs := map[string]*longhorn.Replica{
			localReplica.Name: localReplica,
			strayReplica.Name: strayReplica,
		}

		err := vc.cleanupFailedToScheduleReplicas(v, rs)
		c.Assert(err, IsNil, Commentf(name))

		_, strayKept := rs[strayReplica.Name]
		c.Assert(strayKept, Equals, tc.expectStrayKept, Commentf(name))
		c.Assert(rs[localReplica.Name], NotNil, Commentf(name))
	}
}

func (s *TestSuite) TestReconcileEngineReplicaStateSkipsAutoBalanceForStrictLocalVolume(c *C) {
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = false
	}()

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	nIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	eiIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineImages().Informer().GetIndexer()
	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	knIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	for name, value := range map[types.SettingName]string{
		types.SettingNameDefaultEngineImage:          TestEngineImage,
		types.SettingNameDefaultInstanceManagerImage: TestInstanceManagerImage,
	} {
		setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(),
			initSettingsNameValue(string(name), value), metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(setting)
		c.Assert(err, IsNil)
	}

	engineImage := newEngineImage(TestEngineImage, longhorn.EngineImageStateDeployed)
	engineImage.Status.NodeDeploymentMap = map[string]bool{TestNode1: true, TestNode2: true}
	engineImage, err = lhClient.LonghornV1beta2().EngineImages(TestNamespace).Create(context.TODO(), engineImage, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = eiIndexer.Add(engineImage)
	c.Assert(err, IsNil)

	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning,
		TestNode2, TestNode2, TestIP2,
		map[string]longhorn.InstanceProcess{},
		map[string]longhorn.InstanceProcess{},
		map[string]longhorn.InstanceProcess{},
		longhorn.DataEngineTypeV1,
		TestInstanceManagerImage,
		false,
	)
	im, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	// Node 1 is cordoned, node 2 is where auto-balance would want another replica.
	for _, nodeID := range []string{TestNode1, TestNode2} {
		cordoned := nodeID == TestNode1

		node := newNode(nodeID, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		if cordoned {
			node.Status.Conditions = types.SetCondition(node.Status.Conditions, longhorn.NodeConditionTypeSchedulable,
				longhorn.ConditionStatusFalse, longhorn.NodeConditionReasonKubernetesNodeCordoned, "")
		}
		node, err = lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = nIndexer.Add(node)
		c.Assert(err, IsNil)

		kubeNode := newKubernetesNode(nodeID, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
			corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		kubeNode.Spec.Unschedulable = cordoned
		kubeNode, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = knIndexer.Add(kubeNode)
		c.Assert(err, IsNil)
	}

	testCases := map[string]struct {
		dataLocality    longhorn.DataLocality
		expectedReplica int
	}{
		"strict-local": {
			dataLocality:    longhorn.DataLocalityStrictLocal,
			expectedReplica: 1,
		},
		// Makes sure the fixture does trigger auto-balance.
		"disabled": {
			dataLocality:    longhorn.DataLocalityDisabled,
			expectedReplica: 2,
		},
	}

	for name, tc := range testCases {
		v := newVolume(TestVolumeName, 1)
		v.Spec.DataEngine = longhorn.DataEngineTypeV1
		v.Spec.DataLocality = tc.dataLocality
		v.Spec.ReplicaAutoBalance = longhorn.ReplicaAutoBalanceBestEffort
		v.Spec.NodeID = TestNode1
		v.Status.CurrentNodeID = TestNode1
		v.Status.CurrentImage = TestEngineImage
		v.Status.State = longhorn.VolumeStateAttached
		v.Status.Robustness = longhorn.VolumeRobustnessHealthy

		e := newEngineForVolume(v)
		e.Spec.NodeID = TestNode1
		e.Status.CurrentState = longhorn.InstanceStateRunning

		r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
		r.Spec.HealthyAt = TestTimeNow
		// Auto-balance only counts a replica on a cordoned node while it is running.
		r.Status.CurrentState = longhorn.InstanceStateStopped
		if tc.dataLocality == longhorn.DataLocalityStrictLocal {
			r.Spec.HardNodeAffinity = TestNode1
		}

		e.Spec.ReplicaAddressMap = map[string]string{r.Name: TestIP1}
		e.Status.CurrentReplicaAddressMap = map[string]string{r.Name: TestIP1}
		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{r.Name: longhorn.ReplicaModeRW}
		e.Status.ReplicaTransitionTimeMap = map[string]string{r.Name: TestTimeNow}

		es := map[string]*longhorn.Engine{e.Name: e}
		rs := map[string]*longhorn.Replica{r.Name: r}

		err = vc.ReconcileEngineReplicaState(v, es, rs)
		c.Assert(err, IsNil, Commentf(name))
		c.Assert(rs, HasLen, tc.expectedReplica, Commentf(name))
	}
}

// Moving a strict-local replica off a disk under pressure stays on its node, so auto-balance must still do it.
func (s *TestSuite) TestReconcileEngineReplicaStateAutoBalancesStrictLocalVolumeUnderDiskPressure(c *C) {
	const testDiskPath2 = TestDefaultDataPath + "-2"

	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = false
	}()

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	nIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	eiIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineImages().Informer().GetIndexer()
	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	knIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	for name, value := range map[types.SettingName]string{
		types.SettingNameDefaultEngineImage:                       TestEngineImage,
		types.SettingNameDefaultInstanceManagerImage:              TestInstanceManagerImage,
		types.SettingNameReplicaAutoBalanceDiskPressurePercentage: "80",
	} {
		setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(),
			initSettingsNameValue(string(name), value), metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(setting)
		c.Assert(err, IsNil)
	}

	engineImage := newEngineImage(TestEngineImage, longhorn.EngineImageStateDeployed)
	engineImage.Status.NodeDeploymentMap = map[string]bool{TestNode1: true}
	engineImage, err = lhClient.LonghornV1beta2().EngineImages(TestNamespace).Create(context.TODO(), engineImage, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = eiIndexer.Add(engineImage)
	c.Assert(err, IsNil)

	im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning,
		TestOwnerID1, TestNode1, TestIP1,
		map[string]longhorn.InstanceProcess{},
		map[string]longhorn.InstanceProcess{},
		map[string]longhorn.InstanceProcess{},
		longhorn.DataEngineTypeV1,
		TestInstanceManagerImage,
		false,
	)
	im, err = lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = imIndexer.Add(im)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV1
	v.Spec.DataLocality = longhorn.DataLocalityStrictLocal
	v.Spec.ReplicaAutoBalance = longhorn.ReplicaAutoBalanceBestEffort
	v.Spec.NodeID = TestNode1
	v.Status.CurrentNodeID = TestNode1
	v.Status.CurrentImage = TestEngineImage
	v.Status.State = longhorn.VolumeStateAttached
	v.Status.Robustness = longhorn.VolumeRobustnessHealthy

	e := newEngineForVolume(v)
	e.Spec.NodeID = TestNode1
	e.Status.CurrentState = longhorn.InstanceStateRunning

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.HealthyAt = TestTimeNow
	r.Spec.HardNodeAffinity = TestNode1
	r.Status.CurrentState = longhorn.InstanceStateRunning

	e.Spec.ReplicaAddressMap = map[string]string{r.Name: TestIP1}
	e.Status.CurrentReplicaAddressMap = map[string]string{r.Name: TestIP1}
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{r.Name: longhorn.ReplicaModeRW}
	e.Status.ReplicaTransitionTimeMap = map[string]string{r.Name: TestTimeNow}

	// Disk 1 holds the replica and is under pressure, disk 2 on the same node has room for it.
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	node.Status.DiskStatus[TestDiskID1].StorageAvailable = TestDiskSize / 10
	node.Status.DiskStatus[TestDiskID1].StorageScheduled = TestVolumeSize
	node.Status.DiskStatus[TestDiskID1].ScheduledReplica = map[string]int64{r.Name: TestVolumeSize}
	node.Spec.Disks[TestDiskID2] = longhorn.DiskSpec{
		Type:            longhorn.DiskTypeFilesystem,
		Path:            testDiskPath2,
		DiskDriver:      longhorn.DiskDriverNone,
		AllowScheduling: true,
	}
	disk2Status := node.Status.DiskStatus[TestDiskID1].DeepCopy()
	disk2Status.StorageAvailable = TestDiskAvailableSize
	disk2Status.StorageScheduled = 0
	disk2Status.ScheduledReplica = nil
	disk2Status.DiskUUID = TestDiskID2
	disk2Status.DiskPath = testDiskPath2
	node.Status.DiskStatus[TestDiskID2] = disk2Status
	node, err = lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = nIndexer.Add(node)
	c.Assert(err, IsNil)

	kubeNode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse,
		corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kubeNode, err = kubeClient.CoreV1().Nodes().Create(context.TODO(), kubeNode, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = knIndexer.Add(kubeNode)
	c.Assert(err, IsNil)

	es := map[string]*longhorn.Engine{e.Name: e}
	rs := map[string]*longhorn.Replica{r.Name: r}

	err = vc.ReconcileEngineReplicaState(v, es, rs)
	c.Assert(err, IsNil)
	c.Assert(rs, HasLen, 2)
	for name, replica := range rs {
		if name == r.Name {
			continue
		}
		c.Assert(replica.Spec.HardNodeAffinity, Equals, TestNode1)
	}
}

// setupReplenishReplicasTestInfra builds a degraded 2-replica volume whose replica on TestNode1 has
// failed with the given rebuild failure reason and is still within the volume controller reuse backoff.
func setupReplenishReplicasTestInfra(c *C, rebuildFailedReason string) (
	*VolumeController, *longhorn.Volume, *longhorn.Engine, map[string]*longhorn.Replica, *longhorn.Replica) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	nIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	eiIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineImages().Informer().GetIndexer()
	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	rIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()

	ei := newEngineImage(TestEngineImage, longhorn.EngineImageStateDeployed)
	ei.Status.NodeDeploymentMap[TestNode1] = true
	ei.Status.NodeDeploymentMap[TestNode2] = true
	createdEI, err := lhClient.LonghornV1beta2().EngineImages(TestNamespace).Create(context.TODO(), ei, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(eiIndexer.Add(createdEI), IsNil)

	for _, nodeID := range []string{TestNode1, TestNode2} {
		createdNode, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(),
			newNode(nodeID, TestNamespace, true, longhorn.ConditionStatusTrue, ""), metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(nIndexer.Add(createdNode), IsNil)

		im := newInstanceManager(TestInstanceManagerName+"-"+nodeID, longhorn.InstanceManagerStateRunning,
			TestOwnerID1, nodeID, TestIP1,
			map[string]longhorn.InstanceProcess{}, map[string]longhorn.InstanceProcess{}, map[string]longhorn.InstanceProcess{},
			longhorn.DataEngineTypeV1, TestInstanceManagerImage, false)
		createdIM, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), im, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(imIndexer.Add(createdIM), IsNil)
	}

	settings := map[string]string{
		string(types.SettingNameDefaultEngineImage):          TestEngineImage,
		string(types.SettingNameDefaultInstanceManagerImage): TestInstanceManagerImage,
		// The replenishment wait interval has already passed, so only the reuse backoff can hold a replacement back.
		string(types.SettingNameReplicaReplenishmentWaitInterval): "0",
		string(types.SettingNameReplicaSoftAntiAffinity):          "false",
		string(types.SettingNameReplicaZoneSoftAntiAffinity):      "true",
		string(types.SettingNameReplicaDiskSoftAntiAffinity):      "true",
	}
	for name, value := range settings {
		setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(),
			initSettingsNameValue(name, value), metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(sIndexer.Add(setting), IsNil)
	}

	v := newVolume(TestVolumeName, 2)
	v.Spec.DataEngine = longhorn.DataEngineTypeV1
	v.Spec.NodeID = TestNode1
	v.Status.State = longhorn.VolumeStateAttached
	v.Status.CurrentNodeID = TestNode1
	v.Status.CurrentImage = TestEngineImage
	v.Status.Robustness = longhorn.VolumeRobustnessDegraded
	v.Status.LastDegradedAt = getTestNow()

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV1
	e.Spec.NodeID = TestNode1
	e.Status.CurrentState = longhorn.InstanceStateRunning

	// Keep the healthy replica on a different disk so that the failed replica's disk stays a reuse candidate.
	healthyReplica := newReplicaForVolume(v, e, TestNode2, TestDiskID2)
	healthyReplica.Spec.DataEngine = longhorn.DataEngineTypeV1
	healthyReplica.Spec.HealthyAt = getTestNow()
	healthyReplica.Status.CurrentState = longhorn.InstanceStateRunning
	healthyReplica.Status.IP = TestIP2
	healthyReplica.Status.StorageIP = TestIP2
	healthyReplica.Status.Port = randomPort()

	failedReplica := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	failedReplica.Spec.DataEngine = longhorn.DataEngineTypeV1
	failedReplica.Spec.HealthyAt = getTestNow()
	setReplicaFailedAt(failedReplica, getTestNow())
	failedReplica.Status.Conditions = types.SetCondition(failedReplica.Status.Conditions,
		longhorn.ReplicaConditionTypeRebuildFailed, longhorn.ConditionStatusTrue, rebuildFailedReason, "")

	e.Spec.ReplicaAddressMap = map[string]string{
		healthyReplica.Name: imutil.GetURL(healthyReplica.Status.StorageIP, healthyReplica.Status.Port),
	}
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		healthyReplica.Name: longhorn.ReplicaModeRW,
	}

	rs := map[string]*longhorn.Replica{}
	for _, r := range []*longhorn.Replica{healthyReplica, failedReplica} {
		createdReplica, err := lhClient.LonghornV1beta2().Replicas(TestNamespace).Create(context.TODO(), r, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(rIndexer.Add(createdReplica), IsNil)
		rs[r.Name] = r
	}

	vc.backoff.Next(failedReplica.Name, time.Now())

	return vc, v, e, rs, failedReplica
}

// https://github.com/longhorn/longhorn/issues/13705
func (s *TestSuite) TestReplenishReplicasWaitsForReusableReplicaFailedByNetwork(c *C) {
	vc, v, e, rs, failedReplica := setupReplenishReplicasTestInfra(c, longhorn.ReplicaConditionReasonRebuildFailedDisconnection)

	err := vc.replenishReplicas(v, e, rs, "")
	c.Assert(err, IsNil)

	c.Assert(rs, HasLen, 2)
	c.Assert(rs[failedReplica.Name], NotNil)
	c.Assert(failedReplica.Spec.FailedAt, Not(Equals), "")
}

// A reusable replica is retried rather than replaced, whatever broke its rebuild, so that a replacement
// never lands on the node of the replica it replaces.
func (s *TestSuite) TestReplenishReplicasDoesNotReplaceReusableReplicaWhileRetriesRemain(c *C) {
	vc, v, e, rs, failedReplica := setupReplenishReplicasTestInfra(c, longhorn.ReplicaConditionReasonRebuildFailedGeneral)

	err := vc.replenishReplicas(v, e, rs, "")
	c.Assert(err, IsNil)

	c.Assert(rs, HasLen, 2)
	c.Assert(rs[failedReplica.Name], NotNil)
}

// A data path that keeps breaking on a ready node must not be retried forever.
func (s *TestSuite) TestReplenishReplicasCreatesReplacementWhenReuseRetriesAreExhausted(c *C) {
	vc, v, e, rs, failedReplica := setupReplenishReplicasTestInfra(c, longhorn.ReplicaConditionReasonRebuildFailedDisconnection)
	failedReplica.Spec.RebuildRetryCount = scheduler.FailedReplicaMaxRetryCount

	err := vc.replenishReplicas(v, e, rs, "")
	c.Assert(err, IsNil)

	c.Assert(rs, HasLen, 3)
}

// Reusing a replica must bound connectivity failures, otherwise the retry count never grows.
func (s *TestSuite) TestReplenishReplicasCountsRetryWhenReusingReplicaFailedByNetwork(c *C) {
	vc, v, e, rs, failedReplica := setupReplenishReplicasTestInfra(c, longhorn.ReplicaConditionReasonRebuildFailedDisconnection)
	vc.backoff.DeleteEntry(failedReplica.Name)

	err := vc.replenishReplicas(v, e, rs, "")
	c.Assert(err, IsNil)

	c.Assert(rs, HasLen, 2)
	c.Assert(failedReplica.Spec.FailedAt, Equals, "")
	c.Assert(failedReplica.Spec.RebuildRetryCount, Equals, 1)
}

func (s *TestSuite) TestReconcileEngineReplicaStateV1CanRecoverFromFaultedRobustness(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV1
	v.Status.Robustness = longhorn.VolumeRobustnessFaulted

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV1
	e.Status.CurrentState = longhorn.InstanceStateRunning
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}
	e.Status.ReplicaTransitionTimeMap = map[string]string{}

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.HealthyAt = TestTimeNow
	e.Status.ReplicaModeMap[r.Name] = longhorn.ReplicaModeRW
	e.Status.ReplicaTransitionTimeMap[r.Name] = TestTimeNow

	es := map[string]*longhorn.Engine{e.Name: e}
	rs := map[string]*longhorn.Replica{r.Name: r}

	err = vc.ReconcileEngineReplicaState(v, es, rs)
	c.Assert(err, IsNil)
	c.Assert(v.Status.Robustness, Equals, longhorn.VolumeRobustnessHealthy)
}

func (s *TestSuite) TestCleanupAutoBalancedReplicasSkipsUnstableNodeIfItWorsensBalance(c *C) {
	const testNode3 = "test-node-name-3"

	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = false
	}()

	volume := newVolume(TestVolumeName, 6)
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Spec.ReplicaAutoBalance = longhorn.ReplicaAutoBalanceBestEffort
	volume.Status.State = longhorn.VolumeStateAttached
	volume.Status.Robustness = longhorn.VolumeRobustnessHealthy

	engine := newEngineForVolume(volume)

	makeReplica := func(nodeID string) *longhorn.Replica {
		replica := newReplicaForVolume(volume, engine, nodeID, TestDiskID1)
		replica.Namespace = TestNamespace
		replica.Spec.HealthyAt = TestTimeNow
		replica.Spec.LastHealthyAt = TestTimeNow
		replica.Status.CurrentState = longhorn.InstanceStateRunning
		return replica
	}

	replicas := map[string]*longhorn.Replica{}
	for _, nodeID := range []string{TestNode1, TestNode1, TestNode2, TestNode2, TestNode2, testNode3, testNode3} {
		replica := makeReplica(nodeID)
		replicas[replica.Name] = replica
	}

	longhornNodes := []*longhorn.Node{
		newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(testNode3, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
	}

	baseTime := time.Date(2026, time.March, 22, 12, 0, 0, 0, time.UTC)
	makeKubeNode := func(name string, transition time.Time) *corev1.Node {
		node := newKubernetesNode(name, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(transition)
		return node
	}
	kubeNodes := []*corev1.Node{
		makeKubeNode(TestNode1, baseTime.Add(40*time.Minute)),
		makeKubeNode(TestNode2, baseTime),
		makeKubeNode(testNode3, baseTime),
	}

	lhObjects := []runtime.Object{volume, engine}
	for _, node := range longhornNodes {
		lhObjects = append(lhObjects, node)
	}
	for _, replica := range replicas {
		lhObjects = append(lhObjects, replica)
	}

	kubeObjects := make([]runtime.Object, 0, len(kubeNodes))
	for _, node := range kubeNodes {
		kubeObjects = append(kubeObjects, node)
	}

	lhClient := lhfake.NewSimpleClientset(lhObjects...) // nolint: staticcheck
	kubeClient := fake.NewSimpleClientset(kubeObjects...)
	extensionsClient := apiextensionsfake.NewSimpleClientset()
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	for _, node := range longhornNodes {
		c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node), IsNil)
	}
	for _, node := range kubeNodes {
		c.Assert(informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer().Add(node), IsNil)
	}

	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		ds:             ds,
		eventRecorder:  record.NewFakeRecorder(10),
		nowHandler:     getTestNow,
	}

	cleaned, err := vc.cleanupAutoBalancedReplicas(volume, engine, replicas, replicas)
	c.Assert(err, IsNil)
	c.Assert(cleaned, Equals, true)

	counts := map[string]int{}
	for _, replica := range replicas {
		counts[replica.Spec.NodeID]++
	}

	c.Assert(counts[TestNode1], Equals, 2)
	c.Assert(counts[TestNode2], Equals, 2)
	c.Assert(counts[testNode3], Equals, 2)
}

func (s *TestSuite) TestCleanupReplicaInNotReadyEnvSkipsReplicaWithoutInstanceManager(c *C) {
	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = false
	}()

	volume := newVolume(TestVolumeName, 3)
	volume.Spec.DataEngine = longhorn.DataEngineTypeV1
	volume.Status.State = longhorn.VolumeStateAttached

	engine := newEngineForVolume(volume)

	im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning,
		TestNode1, TestNode1, TestIP1, nil, nil, nil, longhorn.DataEngineTypeV1, TestInstanceManagerImage, false)

	replicas := map[string]*longhorn.Replica{}
	for i := 0; i < 2; i++ {
		replica := newReplicaForVolume(volume, engine, TestNode1, TestDiskID1)
		replica.Namespace = TestNamespace
		replica.Spec.HealthyAt = TestTimeNow
		replica.Status.CurrentState = longhorn.InstanceStateRunning
		replica.Status.InstanceManagerName = im.Name
		replicas[replica.Name] = replica
	}
	stoppedReplica := newReplicaForVolume(volume, engine, TestNode2, TestDiskID1)
	stoppedReplica.Namespace = TestNamespace
	stoppedReplica.Spec.FailedAt = TestTimeNow
	stoppedReplica.Status.CurrentState = longhorn.InstanceStateStopped
	stoppedReplica.Status.InstanceManagerName = ""
	replicas[stoppedReplica.Name] = stoppedReplica

	longhornNodes := []*longhorn.Node{
		newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
	}

	lhObjects := []runtime.Object{volume, engine, im}
	for _, node := range longhornNodes {
		lhObjects = append(lhObjects, node)
	}
	for _, replica := range replicas {
		lhObjects = append(lhObjects, replica)
	}

	lhClient := lhfake.NewSimpleClientset(lhObjects...) // nolint: staticcheck
	kubeClient := fake.NewSimpleClientset()
	extensionsClient := apiextensionsfake.NewSimpleClientset()
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	for _, node := range longhornNodes {
		c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node), IsNil)
	}
	c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer().Add(im), IsNil)

	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		ds:             ds,
		eventRecorder:  record.NewFakeRecorder(10),
		nowHandler:     getTestNow,
	}

	cleaned, err := vc.cleanupReplicaInNotReadyEnv(volume, replicas)
	c.Assert(err, IsNil)
	c.Assert(cleaned, Equals, false)
	c.Assert(replicas, HasLen, 3)
}

func (s *TestSuite) TestIsV2EngineSwitchoverInProgress(c *C) {
	testCases := []struct {
		name     string
		volume   *longhorn.Volume
		engine   *longhorn.Engine
		target   string
		expected bool
	}{
		{
			name: "v2 split target with current engine mismatch",
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					DataEngine:   longhorn.DataEngineTypeV2,
					NodeID:       TestNode1,
					EngineNodeID: TestNode2,
				},
				Status: longhorn.VolumeStatus{
					CurrentNodeID:       TestNode1,
					CurrentEngineNodeID: TestNode1,
				},
			},
			engine: &longhorn.Engine{
				Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode1}},
			},
			target:   TestNode2,
			expected: true,
		},
		{
			name: "v2 already switched",
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					DataEngine:   longhorn.DataEngineTypeV2,
					NodeID:       TestNode1,
					EngineNodeID: TestNode2,
				},
				Status: longhorn.VolumeStatus{
					CurrentNodeID:       TestNode1,
					CurrentEngineNodeID: TestNode2,
				},
			},
			engine: &longhorn.Engine{
				Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode2}},
			},
			target:   TestNode2,
			expected: false,
		},
		{
			name: "v2 transition window still in progress",
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					DataEngine:   longhorn.DataEngineTypeV2,
					NodeID:       TestNode1,
					EngineNodeID: TestNode2,
				},
				Status: longhorn.VolumeStatus{
					CurrentNodeID:       TestNode1,
					CurrentEngineNodeID: TestNode2,
				},
			},
			engine: &longhorn.Engine{
				Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode1}},
			},
			target:   TestNode2,
			expected: true,
		},
		{
			name: "v1 never uses split switchover",
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					DataEngine:   longhorn.DataEngineTypeV1,
					NodeID:       TestNode1,
					EngineNodeID: TestNode2,
				},
				Status: longhorn.VolumeStatus{
					CurrentNodeID:       TestNode1,
					CurrentEngineNodeID: TestNode1,
				},
			},
			engine: &longhorn.Engine{
				Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode1}},
			},
			target:   TestNode2,
			expected: false,
		},
		{
			name: "detached volume is not in live switchover",
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					DataEngine:   longhorn.DataEngineTypeV2,
					NodeID:       TestNode1,
					EngineNodeID: TestNode2,
				},
				Status: longhorn.VolumeStatus{
					CurrentNodeID:       "",
					CurrentEngineNodeID: TestNode1,
				},
			},
			engine: &longhorn.Engine{
				Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode1}},
			},
			target:   TestNode2,
			expected: false,
		},
	}

	for _, tc := range testCases {
		c.Assert(isV2EngineSwitchoverInProgress(tc.volume, tc.engine, tc.target), Equals, tc.expected, Commentf("case=%s", tc.name))
	}
}

func (s *TestSuite) TestEngineFrontendHelpers(c *C) {
	efs := map[string]*longhorn.EngineFrontend{
		"vol-ef-0": {
			ObjectMeta: metav1.ObjectMeta{Name: "vol-ef-0"},
			Spec: longhorn.EngineFrontendSpec{
				InstanceSpec: longhorn.InstanceSpec{
					NodeID:      TestNode1,
					DesireState: longhorn.InstanceStateRunning,
				},
			},
			Status: longhorn.EngineFrontendStatus{
				InstanceStatus: longhorn.InstanceStatus{CurrentState: longhorn.InstanceStateRunning},
				Endpoint:       "/dev/longhorn/vol",
			},
		},
		"vol-ef-1": {
			ObjectMeta: metav1.ObjectMeta{Name: "vol-ef-1"},
			Spec: longhorn.EngineFrontendSpec{
				InstanceSpec: longhorn.InstanceSpec{
					NodeID:      TestNode2,
					DesireState: longhorn.InstanceStateRunning,
				},
			},
			Status: longhorn.EngineFrontendStatus{
				InstanceStatus: longhorn.InstanceStatus{CurrentState: longhorn.InstanceStateStopped},
			},
		},
	}

	ef, err := getEngineFrontendForNode(efs, TestNode2)
	c.Assert(err, IsNil)
	c.Assert(ef, NotNil)
	c.Assert(ef.Name, Equals, "vol-ef-1")

	c.Assert(isEngineFrontendReadyForNode(efs, TestNode1), Equals, true)
	c.Assert(isEngineFrontendReadyForNode(efs, TestNode2), Equals, false)
	c.Assert(isEngineFrontendReadyForNode(efs, "node-3"), Equals, false)

	efs["vol-ef-1"].Spec.DesireState = longhorn.InstanceStateRunning
	efs["vol-ef-1"].Status.CurrentState = longhorn.InstanceStateRunning
	efs["vol-ef-1"].Spec.DisableFrontend = true
	c.Assert(isEngineFrontendReadyForNode(efs, TestNode2), Equals, true)

	efs["vol-ef-1"].Spec.DisableFrontend = false
	efs["vol-ef-1"].Spec.Frontend = longhorn.VolumeFrontendEmpty
	c.Assert(isEngineFrontendReadyForNode(efs, TestNode2), Equals, true)
}

func (s *TestSuite) TestProcessMigrationV2CreatesMigrationEngineFrontend(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	nodeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	engineFrontendIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	createdNode, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = nodeIndexer.Add(createdNode)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.Migratable = true
	v.Spec.AccessMode = longhorn.AccessModeReadWriteMany
	v.Spec.NodeID = TestNode1
	v.Spec.MigrationNodeID = TestNode2
	v.Status.CurrentNodeID = TestNode1
	v.Status.CurrentImage = TestEngineImage
	v.Status.Robustness = longhorn.VolumeRobustnessHealthy

	currentEngine := newEngineForVolume(v)
	currentEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	currentEngine.Spec.Active = true
	currentEngine.Spec.NodeID = TestNode1
	currentEngine.Spec.DesireState = longhorn.InstanceStateRunning
	currentEngine.Status.CurrentState = longhorn.InstanceStateRunning

	currentReplica := newReplicaForVolume(v, currentEngine, TestNode1, TestDiskID1)
	currentReplica.Spec.DesireState = longhorn.InstanceStateRunning
	currentReplica.Status.CurrentState = longhorn.InstanceStateRunning
	currentReplica.Status.IP = randomIP()
	currentReplica.Status.StorageIP = currentReplica.Status.IP
	currentReplica.Status.Port = randomPort()
	currentEngine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{
		currentReplica.Name: longhorn.ReplicaModeRW,
	}

	migrationEngine := newEngineForVolume(v)
	migrationEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	migrationEngine.Spec.Active = false
	migrationEngine.Spec.NodeID = TestNode2
	migrationEngine.Spec.DesireState = longhorn.InstanceStateRunning
	migrationEngine.Status.CurrentState = longhorn.InstanceStateRunning
	migrationEngine.Status.IP = randomIP()
	migrationEngine.Status.StorageIP = randomIP()
	migrationEngine.Status.Port = randomPort()

	migrationReplica := currentReplica.DeepCopy()
	migrationReplica.Name = currentReplica.Name + "-migration"
	migrationReplica.Spec.EngineName = ""
	migrationReplica.Spec.MigrationEngineName = migrationEngine.Name
	migrationReplica.Status.IP = randomIP()
	migrationReplica.Status.StorageIP = migrationReplica.Status.IP
	migrationReplica.Status.Port = randomPort()
	migrationEngine.Spec.ReplicaAddressMap = map[string]string{
		migrationReplica.Name: imutil.GetURL(migrationReplica.Status.StorageIP, migrationReplica.Status.Port),
	}

	currentEngineFrontend := newEngineFrontendForVolume(v, currentEngine.Name, TestNode1, "")
	currentEngineFrontend.Spec.DesireState = longhorn.InstanceStateRunning
	currentEngineFrontend.Status.CurrentState = longhorn.InstanceStateRunning
	currentEngineFrontend.Status.Endpoint = "/dev/longhorn/" + v.Name

	createdCurrentEngineFrontend, err := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Create(context.TODO(), currentEngineFrontend, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	err = engineFrontendIndexer.Add(createdCurrentEngineFrontend)
	c.Assert(err, IsNil)

	es := map[string]*longhorn.Engine{
		currentEngine.Name:   currentEngine,
		migrationEngine.Name: migrationEngine,
	}
	rs := map[string]*longhorn.Replica{
		currentReplica.Name:   currentReplica,
		migrationReplica.Name: migrationReplica,
	}
	efs := map[string]*longhorn.EngineFrontend{
		currentEngineFrontend.Name: currentEngineFrontend,
	}

	_, err = vc.processMigration(v, es, rs, efs)
	c.Assert(err, IsNil)
	c.Assert(v.Status.CurrentMigrationNodeID, Equals, TestNode2)

	migrationEngineFrontend, err := getEngineFrontendForNode(efs, TestNode2)
	c.Assert(err, IsNil)
	c.Assert(migrationEngineFrontend, NotNil)
	c.Assert(migrationEngineFrontend.Name, Equals, types.GenerateEngineFrontendNameForVolume(v.Name, currentEngineFrontend.Name))
	c.Assert(migrationEngineFrontend.Spec.NodeID, Equals, TestNode2)
	c.Assert(migrationEngineFrontend.Spec.EngineName, Equals, migrationEngine.Name)
	c.Assert(migrationEngineFrontend.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
	c.Assert(migrationEngineFrontend.Spec.TargetIP, Equals, migrationEngine.Status.StorageIP)
	c.Assert(migrationEngineFrontend.Spec.TargetIP, Not(Equals), migrationEngine.Status.IP)
	c.Assert(migrationEngineFrontend.Spec.TargetPort, Equals, migrationEngine.Status.Port)
}

func (s *TestSuite) TestProcessMigrationV2RollbackCleanupRemovesExtraEngineFrontend(c *C) {
	datastore.SkipListerCheck = true

	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	engineFrontendIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer()

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.Migratable = true
	v.Spec.AccessMode = longhorn.AccessModeReadWriteMany
	v.Spec.NodeID = TestNode1
	v.Status.CurrentNodeID = TestNode1
	v.Status.CurrentImage = TestEngineImage
	v.Status.CurrentMigrationNodeID = TestNode2

	currentEngine := newEngineForVolume(v)
	currentEngine.Spec.DataEngine = longhorn.DataEngineTypeV2
	currentEngine.Spec.Active = true
	currentEngine.Spec.NodeID = TestNode1

	currentEngineFrontend := newEngineFrontendForVolume(v, currentEngine.Name, TestNode1, "")
	currentEngineFrontend.Spec.DesireState = longhorn.InstanceStateRunning
	currentEngineFrontend.Status.CurrentState = longhorn.InstanceStateRunning
	currentEngineFrontend.Status.Endpoint = "/dev/longhorn/" + v.Name

	extraEngineFrontend := newEngineFrontendForVolume(v, currentEngine.Name, TestNode2, currentEngineFrontend.Name)
	extraEngineFrontend.Spec.DesireState = longhorn.InstanceStateRunning
	extraEngineFrontend.Status.CurrentState = longhorn.InstanceStateRunning
	extraEngineFrontend.Status.Endpoint = "/dev/longhorn/" + v.Name + "-migrating"

	for _, ef := range []*longhorn.EngineFrontend{currentEngineFrontend, extraEngineFrontend} {
		created, createErr := lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Create(context.TODO(), ef, metav1.CreateOptions{})
		c.Assert(createErr, IsNil)
		createErr = engineFrontendIndexer.Add(created)
		c.Assert(createErr, IsNil)
	}

	es := map[string]*longhorn.Engine{
		currentEngine.Name: currentEngine,
	}
	rs := map[string]*longhorn.Replica{}
	efs := map[string]*longhorn.EngineFrontend{
		currentEngineFrontend.Name: currentEngineFrontend,
		extraEngineFrontend.Name:   extraEngineFrontend,
	}

	waiting, err := vc.processMigration(v, es, rs, efs)
	c.Assert(err, IsNil)
	c.Assert(waiting, Equals, true)
	waiting, err = vc.processMigration(v, es, rs, efs)
	c.Assert(err, IsNil)
	c.Assert(waiting, Equals, false)
	c.Assert(v.Status.CurrentMigrationNodeID, Equals, "")
	c.Assert(efs[currentEngineFrontend.Name], NotNil)
	c.Assert(efs[extraEngineFrontend.Name], IsNil)

	_, err = lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Get(context.TODO(), extraEngineFrontend.Name, metav1.GetOptions{})
	c.Assert(err, NotNil)
}

// The extra engine must stay untouched until its engine frontend is gone, otherwise the NVMe-oF target disappears under
// a connected initiator. Ref: https://github.com/longhorn/longhorn/issues/14817
func (s *TestSuite) TestMigrationV2DeletesExtraEngineFrontendBeforeExtraEngine(c *C) {
	datastore.SkipListerCheck = true

	// The volume is migrated from TestNode1 to TestNode2.
	testCases := map[string]struct {
		specNodeID      string // the node the volume ends up on
		expectOldRemain bool
	}{
		"confirmation": {specNodeID: TestNode2, expectOldRemain: false},
		"rollback":     {specNodeID: TestNode1, expectOldRemain: true},
	}

	for name, tc := range testCases {
		c.Logf("testing %v", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
		c.Assert(err, IsNil)
		lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()

		v := newVolume(TestVolumeName, 1)
		v.Spec.DataEngine = longhorn.DataEngineTypeV2
		v.Spec.Migratable = true
		v.Spec.AccessMode = longhorn.AccessModeReadWriteMany
		v.Spec.NodeID = tc.specNodeID
		v.Status.CurrentNodeID = TestNode1
		v.Status.CurrentEngineNodeID = TestNode1
		v.Status.CurrentImage = TestEngineImage
		v.Status.CurrentMigrationNodeID = TestNode2

		es := map[string]*longhorn.Engine{}
		rs := map[string]*longhorn.Replica{}
		efs := map[string]*longhorn.EngineFrontend{}
		addInstances := func(nodeID, currentEngineName, currentEFName string) (*longhorn.Engine, *longhorn.EngineFrontend) {
			e := newEngineForVolume(v)
			e.Name = types.GenerateEngineNameForVolume(v.Name, currentEngineName)
			e.Spec.Active = currentEngineName == ""
			e.Spec.NodeID = nodeID
			e.Spec.DesireState = longhorn.InstanceStateRunning
			e, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), e, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			c.Assert(lhInformers.Engines().Informer().GetIndexer().Add(e), IsNil)
			es[e.Name] = e

			ef := newEngineFrontendForVolume(v, e.Name, nodeID, currentEFName)
			ef.Spec.DesireState = longhorn.InstanceStateRunning
			ef.Status.CurrentState = longhorn.InstanceStateRunning
			ef, err = lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Create(context.TODO(), ef, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			c.Assert(lhInformers.EngineFrontends().Informer().GetIndexer().Add(ef), IsNil)
			efs[ef.Name] = ef
			return e, ef
		}
		oldEngine, oldEF := addInstances(TestNode1, "", "")
		newEngine, newEF := addInstances(TestNode2, oldEngine.Name, oldEF.Name)
		remainEngine, remainEF, extraEngine, extraEF := newEngine, newEF, oldEngine, oldEF
		if tc.expectOldRemain {
			remainEngine, remainEF, extraEngine, extraEF = oldEngine, oldEF, newEngine, newEF
		}

		// The first sync deletes the extra engine frontend only.
		statusBefore := v.Status.DeepCopy()
		waiting, err := vc.processMigration(v, es, rs, efs)
		c.Assert(err, IsNil)
		c.Assert(waiting, Equals, true)
		_, err = lhClient.LonghornV1beta2().EngineFrontends(TestNamespace).Get(context.TODO(), extraEF.Name, metav1.GetOptions{})
		c.Assert(apierrors.IsNotFound(err), Equals, true)

		// The next syncs wait while the finalizer still holds the extra engine frontend.
		now := metav1.Now()
		extraEF.DeletionTimestamp = &now
		efs[extraEF.Name] = extraEF
		waiting, err = vc.processMigration(v, es, rs, efs)
		c.Assert(err, IsNil)
		c.Assert(waiting, Equals, true)
		c.Assert(v.Status, DeepEquals, *statusBefore)
		e, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Get(context.TODO(), extraEngine.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(e.Spec.DesireState, Equals, longhorn.InstanceStateRunning)

		// The extra engine is deleted once the extra engine frontend is gone.
		delete(efs, extraEF.Name)
		waiting, err = vc.processMigration(v, es, rs, efs)
		c.Assert(err, IsNil)
		c.Assert(waiting, Equals, false)
		_, err = lhClient.LonghornV1beta2().Engines(TestNamespace).Get(context.TODO(), extraEngine.Name, metav1.GetOptions{})
		c.Assert(apierrors.IsNotFound(err), Equals, true)
		c.Assert(remainEngine.Spec.Active, Equals, true)
		c.Assert(remainEF.Spec.Active, Equals, true)
		c.Assert(v.Status.CurrentNodeID, Equals, tc.specNodeID)
		c.Assert(v.Status.CurrentMigrationNodeID, Equals, "")
	}
}

// A migration that is still running, or was never started, must not be affected.
func (s *TestSuite) TestProcessMigrationV2KeepsEngineFrontendsOfOngoingMigration(c *C) {
	vc := &VolumeController{baseController: newBaseController("test", logrus.StandardLogger())}

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.Migratable = true
	v.Spec.AccessMode = longhorn.AccessModeReadWriteMany
	v.Spec.NodeID = TestNode1
	v.Status.CurrentNodeID = TestNode1

	e := newEngineForVolume(v)
	es := map[string]*longhorn.Engine{e.Name: e}
	rs := map[string]*longhorn.Replica{}
	oldEF := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	efs := map[string]*longhorn.EngineFrontend{oldEF.Name: oldEF}
	waiting, err := vc.processMigration(v, es, rs, efs)
	c.Assert(err, IsNil)
	c.Assert(waiting, Equals, false)

	v.Spec.MigrationNodeID = TestNode2
	v.Status.CurrentMigrationNodeID = TestNode2
	newEF := newEngineFrontendForVolume(v, "e-1", TestNode2, oldEF.Name)
	efs[newEF.Name] = newEF
	waiting, err = vc.processMigration(v, es, rs, efs)
	c.Assert(err, IsNil)
	c.Assert(waiting, Equals, false)
	c.Assert(efs, HasLen, 2)
}

func (s *TestSuite) TestShouldRejectEngineNodeMismatch(c *C) {
	testCases := []struct {
		name                 string
		volume               *longhorn.Volume
		engine               *longhorn.Engine
		switchoverInProgress bool
		expected             bool
	}{
		{
			name: "v2 switchover in progress allows mismatch",
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					DataEngine:   longhorn.DataEngineTypeV2,
					NodeID:       TestNode1,
					EngineNodeID: TestNode2,
				},
				Status: longhorn.VolumeStatus{
					CurrentNodeID:       TestNode1,
					CurrentEngineNodeID: TestNode1,
				},
			},
			engine: &longhorn.Engine{
				Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode1}},
			},
			switchoverInProgress: true,
			expected:             false,
		},
		{
			name: "v2 no switchover rejects mismatch",
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					DataEngine:   longhorn.DataEngineTypeV2,
					NodeID:       TestNode1,
					EngineNodeID: TestNode2,
				},
				Status: longhorn.VolumeStatus{
					CurrentNodeID:       TestNode1,
					CurrentEngineNodeID: TestNode2,
				},
			},
			engine: &longhorn.Engine{
				Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode1}},
			},
			switchoverInProgress: false,
			expected:             true,
		},
		{
			name: "v1 rejects mismatch",
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					DataEngine: longhorn.DataEngineTypeV1,
					NodeID:     TestNode1,
				},
				Status: longhorn.VolumeStatus{
					CurrentNodeID: TestNode1,
				},
			},
			engine: &longhorn.Engine{
				Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode2}},
			},
			switchoverInProgress: false,
			expected:             true,
		},
		{
			name: "already on target does not reject",
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					DataEngine: longhorn.DataEngineTypeV2,
					NodeID:     TestNode1,
				},
				Status: longhorn.VolumeStatus{
					CurrentNodeID: TestNode1,
				},
			},
			engine: &longhorn.Engine{
				Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode1}},
			},
			switchoverInProgress: false,
			expected:             false,
		},
	}

	for _, tc := range testCases {
		c.Assert(shouldRejectEngineNodeMismatch(tc.volume, tc.engine, tc.switchoverInProgress), Equals, tc.expected, Commentf("case=%s", tc.name))
	}
}

func (s *TestSuite) TestEngineSwitchoverTransitionWindowDoesNotRejectMismatch(c *C) {
	v := &longhorn.Volume{
		Spec: longhorn.VolumeSpec{
			DataEngine:   longhorn.DataEngineTypeV2,
			NodeID:       TestNode1,
			EngineNodeID: TestNode2,
		},
		Status: longhorn.VolumeStatus{
			CurrentNodeID:       TestNode1,
			CurrentEngineNodeID: TestNode2,
		},
	}

	e := &longhorn.Engine{
		Spec: longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{NodeID: TestNode1}},
	}

	targetEngineNodeID := TestNode2
	switchoverInProgress := isV2EngineSwitchoverInProgress(v, e, targetEngineNodeID)

	c.Assert(switchoverInProgress, Equals, true)
	c.Assert(shouldRejectEngineNodeMismatch(v, e, switchoverInProgress), Equals, false)
}

func (s *TestSuite) TestCheckReplicaDiskPressuredSchedulableCandidatesSkipUnhealthyDisk(c *C) {
	testCases := map[string]struct {
		targetDiskState longhorn.HealthDataHealthStatus
		expectCandidate bool
	}{
		"healthy target disk is a candidate": {
			targetDiskState: longhorn.HealthDataStatusPassed,
			expectCandidate: true,
		},
		"unhealthy target disk is skipped": {
			targetDiskState: longhorn.HealthDataStatusFailed,
			expectCandidate: false,
		},
	}

	for name, tc := range testCases {
		c.Logf("testing %v", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		nIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

		vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
		c.Assert(err, IsNil)

		setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(),
			initSettingsNameValue(string(types.SettingNameReplicaAutoBalanceDiskPressurePercentage), "90"), metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(sIndexer.Add(setting), IsNil)

		v := newVolume(TestVolumeName, 1)
		r := newReplicaForVolume(v, newEngineForVolume(v), TestNode1, TestDiskID1)

		node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		node.Status.DiskStatus[TestDiskID1].ScheduledReplica = map[string]int64{r.Name: v.Spec.Size}
		node.Spec.Disks[TestDiskID2] = node.Spec.Disks[TestDiskID1]
		targetDiskStatus := node.Status.DiskStatus[TestDiskID1].DeepCopy()
		targetDiskStatus.DiskUUID = TestDiskID2
		targetDiskStatus.ScheduledReplica = map[string]int64{}
		targetDiskStatus.HealthData = map[string]longhorn.HealthData{
			"sda": {Source: longhorn.HealthDataSourceSMART, HealthStatus: tc.targetDiskState},
		}
		node.Status.DiskStatus[TestDiskID2] = targetDiskStatus
		c.Assert(nIndexer.Add(node), IsNil)

		err = vc.checkReplicaDiskPressuredSchedulableCandidates(v, r)
		if tc.expectCandidate {
			c.Assert(err, IsNil, Commentf("scenario: %s", name))
		} else {
			c.Assert(err, ErrorMatches, "no reschedulable candidates found for replica in disk pressure", Commentf("scenario: %s", name))
		}
	}
}

func (s *TestSuite) TestReconcileLocalVolumeActualSize(c *C) {
	// The volume mutating webhook stamps the provisioning mode of every local
	// volume, so an empty mode does not occur.
	tests := []struct {
		mode     longhorn.ProvisioningMode
		expected int64
	}{
		{mode: longhorn.ProvisioningModeThick, expected: TestVolumeSize},
		{mode: longhorn.ProvisioningModeThin, expected: 0},
	}

	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		eventRecorder:  record.NewFakeRecorder(100),
	}
	for _, test := range tests {
		v := newVolume(TestVolumeName, 1)
		v.Spec.DataEngine = longhorn.DataEngineTypeLocal
		v.Spec.ProvisioningMode = test.mode

		err := vc.reconcileVolumeSize(v, nil, nil, nil)
		c.Assert(err, IsNil)
		c.Assert(v.Status.ActualSize, Equals, test.expected)
	}
}

func (s *TestSuite) TestLocalUnknownInstanceKeepsAttachedVolumeIntact(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeLocal
	v.Spec.NodeID = TestNode1
	v.Status.CurrentNodeID = TestNode1
	v.Status.State = longhorn.VolumeStateAttached
	v.Status.Robustness = longhorn.VolumeRobustnessHealthy

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeLocal
	e.Spec.NodeID = TestNode1
	e.Spec.DesireState = longhorn.InstanceStateRunning
	e.Status.CurrentState = longhorn.InstanceStateRunning

	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.DataEngine = longhorn.DataEngineTypeLocal
	r.Spec.DesireState = longhorn.InstanceStateRunning
	r.Status.CurrentState = longhorn.InstanceStateUnknown

	es := map[string]*longhorn.Engine{e.Name: e}
	rs := map[string]*longhorn.Replica{r.Name: r}

	err = vc.ReconcileEngineReplicaState(v, es, rs)
	c.Assert(err, IsNil)
	c.Assert(v.Status.State, Equals, longhorn.VolumeStateAttached)
	c.Assert(v.Status.Robustness, Equals, longhorn.VolumeRobustnessUnknown)
	c.Assert(v.Status.RemountRequestedAt, Equals, "")
	c.Assert(r.Spec.FailedAt, Equals, "")
	c.Assert(r.Spec.DesireState, Equals, longhorn.InstanceStateRunning)

	err = vc.reconcileAttachDetachStateMachine(v, e, rs, nil, false, logrus.WithField("volume", v.Name))
	c.Assert(err, IsNil)
	c.Assert(v.Status.State, Equals, longhorn.VolumeStateAttached)
	c.Assert(v.Status.CurrentNodeID, Equals, TestNode1)
	c.Assert(e.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
	c.Assert(r.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
}

func (s *TestSuite) TestUnknownInitiatorOnlyEngineFrontendKeepsAttachedVolumeIntact(c *C) {
	const staleTargetIP = "10.0.0.99"

	for name, initiatorOnly := range map[string]bool{"initiator-only": true, "full": false} {
		c.Logf("testing %v", name)
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
		c.Assert(err, IsNil)

		v := newVolume(TestVolumeName, 1)
		v.Spec.DataEngine = longhorn.DataEngineTypeV2
		v.Spec.NodeID = TestNode1
		v.Spec.EngineNodeID = TestNode2
		v.Status.CurrentNodeID = TestNode1
		v.Status.State = longhorn.VolumeStateAttached
		v.Status.Robustness = longhorn.VolumeRobustnessHealthy

		e := newEngineForVolume(v)
		e.Spec.DataEngine = longhorn.DataEngineTypeV2
		e.Spec.NodeID = TestNode2
		e.Spec.DesireState = longhorn.InstanceStateRunning
		e.Status.CurrentState = longhorn.InstanceStateRunning
		e.Status.IP = TestIP2
		e.Status.StorageIP = TestIP2
		e.Status.Port = TestPort1

		im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateStarting, TestOwnerID1, TestNode1, TestIP1,
			nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		im.Status.DataEngineStatus.V2.InitiatorOnly = initiatorOnly
		c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer().Add(im), IsNil)

		ef := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
		ef.Spec.DesireState = longhorn.InstanceStateRunning
		ef.Spec.TargetIP = staleTargetIP
		ef.Spec.TargetPort = TestPort1
		ef.Status.CurrentState = longhorn.InstanceStateUnknown
		ef.Status.InstanceManagerName = im.Name
		if initiatorOnly {
			ef.Status.Conditions = types.SetCondition(ef.Status.Conditions, longhorn.InstanceConditionTypeWaitingForInstanceManager, longhorn.ConditionStatusTrue, "", "")
		}
		c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer().Add(ef), IsNil)

		r := newReplicaForVolume(v, e, TestNode2, TestDiskID1)
		r.Spec.DataEngine = longhorn.DataEngineTypeV2
		r.Spec.DesireState = longhorn.InstanceStateRunning
		r.Spec.HealthyAt = getTestNow()
		r.Status.CurrentState = longhorn.InstanceStateRunning
		r.Status.IP = TestIP2
		r.Status.StorageIP = TestIP2
		r.Status.Port = TestPort1

		lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()
		c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")), IsNil)
		c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, "")), IsNil)
		storageIM := newInstanceManager("instance-manager-storage", longhorn.InstanceManagerStateRunning, TestOwnerID1, TestNode2, TestIP2,
			nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		c.Assert(lhInformers.InstanceManagers().Informer().GetIndexer().Add(storageIM), IsNil)
		r.Status.InstanceManagerName = storageIM.Name

		e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{r.Name: longhorn.ReplicaModeRW}

		es := map[string]*longhorn.Engine{e.Name: e}
		rs := map[string]*longhorn.Replica{r.Name: r}
		efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}

		err = vc.ReconcileEngineReplicaState(v, es, rs)
		c.Assert(err, IsNil)
		if initiatorOnly {
			c.Assert(v.Status.Robustness, Equals, longhorn.VolumeRobustnessUnknown)
		} else {
			c.Assert(v.Status.Robustness, Equals, longhorn.VolumeRobustnessHealthy)
		}

		err = vc.reconcileAttachDetachStateMachine(v, e, rs, efs, false, logrus.WithField("volume", v.Name))
		c.Assert(err, IsNil)
		c.Assert(v.Status.State, Equals, longhorn.VolumeStateAttached)
		c.Assert(v.Status.CurrentNodeID, Equals, TestNode1)
		c.Assert(ef.Spec.TargetIP, Equals, TestIP2)
	}
}

func (s *TestSuite) TestLocalVolumeNeverReplacesOrEvictsReplica(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	// A schedulable node with an LVM disk and the provisioning-mode setting
	// the scheduler reads for LVM disks. Without them the unguarded paths
	// would fail softly at scheduling and the test could not tell the
	// difference; with them the unguarded code reuses the failed replica or
	// creates a second one, which the assertions below catch.
	nIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
	knIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
	sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	diskSpec := node.Spec.Disks[TestDiskID1]
	diskSpec.Type = longhorn.DiskTypeLVM
	node.Spec.Disks[TestDiskID1] = diskSpec
	node.Status.DiskStatus[TestDiskID1].Type = longhorn.DiskTypeLVM
	n, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(nIndexer.Add(n), IsNil)
	knode := newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
	kn, err := kubeClient.CoreV1().Nodes().Create(context.TODO(), knode, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(knIndexer.Add(kn), IsNil)
	for _, setting := range []*longhorn.Setting{
		newSetting(string(types.SettingNameDefaultEngineImage), TestEngineImage),
		newSetting(string(types.SettingNameDefaultInstanceManagerImage), TestInstanceManagerImage),
	} {
		st, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(sIndexer.Add(st), IsNil)
	}
	// The scheduler also wants a running local instance manager and a ready
	// engine image on the node.
	imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	im, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(context.TODO(), newInstanceManager(
		TestInstanceManagerName+"-"+TestNode1, longhorn.InstanceManagerStateRunning,
		TestOwnerID1, TestNode1, TestIP1,
		map[string]longhorn.InstanceProcess{}, map[string]longhorn.InstanceProcess{}, map[string]longhorn.InstanceProcess{},
		longhorn.DataEngineTypeLocal, TestInstanceManagerImage, false), metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(imIndexer.Add(im), IsNil)
	eiIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineImages().Informer().GetIndexer()
	engineImage := newEngineImage(TestEngineImage, longhorn.EngineImageStateDeployed)
	engineImage.Status.NodeDeploymentMap[TestNode1] = true
	ei, err := lhClient.LonghornV1beta2().EngineImages(TestNamespace).Create(context.TODO(), engineImage, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(eiIndexer.Add(ei), IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeLocal
	v.Spec.NodeID = TestNode1
	v.Status.CurrentNodeID = TestNode1
	v.Status.State = longhorn.VolumeStateAttached
	v.Status.Robustness = longhorn.VolumeRobustnessFaulted

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeLocal
	e.Spec.NodeID = TestNode1
	e.Spec.DesireState = longhorn.InstanceStateRunning
	e.Status.CurrentState = longhorn.InstanceStateRunning

	// The only replica has failed and asks for eviction: in v1 both would
	// schedule a replacement. A local replica is the data itself, so neither
	// path may create another one.
	r := newReplicaForVolume(v, e, TestNode1, TestDiskID1)
	r.Spec.DataEngine = longhorn.DataEngineTypeLocal
	r.Spec.DesireState = longhorn.InstanceStateRunning
	r.Spec.HealthyAt = getTestNow()
	r.Spec.LastHealthyAt = r.Spec.HealthyAt
	r.Spec.FailedAt = getTestNow()
	r.Spec.EvictionRequested = true
	r.Status.CurrentState = longhorn.InstanceStateError

	rs := map[string]*longhorn.Replica{r.Name: r}

	failedAt := r.Spec.FailedAt
	healthyAt := r.Spec.HealthyAt

	err = vc.replenishReplicas(v, e, rs, "")
	c.Assert(err, IsNil)
	fakeRecorder := record.NewFakeRecorder(10)
	vc.eventRecorder = fakeRecorder
	err = vc.EvictReplicas(v, e, rs, 0)
	c.Assert(err, IsNil)

	// The refused eviction must be surfaced, not silently ignored.
	select {
	case event := <-fakeRecorder.Events:
		c.Assert(event, Matches, ".*Warning.*cannot be evicted.*")
	default:
		c.Fatal("expected a warning event for the refused local replica eviction")
	}

	// Neither reused as a rebuilding replica ...
	c.Assert(r.Spec.FailedAt, Equals, failedAt)
	c.Assert(r.Spec.HealthyAt, Equals, healthyAt)
	// ... nor replaced by a second one.
	c.Assert(len(rs), Equals, 1)
	_, exists := rs[r.Name]
	c.Assert(exists, Equals, true)
	replicas, err := lhClient.LonghornV1beta2().Replicas(TestNamespace).List(context.TODO(), metav1.ListOptions{})
	c.Assert(err, IsNil)
	c.Assert(len(replicas.Items), Equals, 0)
}

func newVolume(name string, replicaCount int) *longhorn.Volume {
	return &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Finalizers: []string{
				longhorn.SchemeGroupVersion.Group,
			},
		},
		Spec: longhorn.VolumeSpec{
			Frontend:            longhorn.VolumeFrontendBlockDev,
			NumberOfReplicas:    replicaCount,
			Size:                TestVolumeSize,
			StaleReplicaTimeout: TestVolumeStaleTimeout,
			Image:               TestEngineImage,
			DataEngine:          longhorn.DataEngineTypeV1,
			BackupTargetName:    TestBackupTargetName,
		},
		Status: longhorn.VolumeStatus{
			OwnerID: TestOwnerID1,
			Conditions: []longhorn.Condition{
				{
					Type:   string(longhorn.VolumeConditionTypeWaitForBackingImage),
					Status: longhorn.ConditionStatusFalse,
				},
				{
					Type:   string(longhorn.VolumeConditionTypeTooManySnapshots),
					Status: longhorn.ConditionStatusFalse,
				},
				{
					Type:   string(longhorn.VolumeConditionTypeScheduled),
					Status: longhorn.ConditionStatusTrue,
				},
			},
		},
	}
}

func newEngineForVolume(v *longhorn.Volume) *longhorn.Engine {
	return &longhorn.Engine{
		ObjectMeta: metav1.ObjectMeta{
			Name:      v.Name + "-e-" + util.RandomID(),
			Namespace: TestNamespace,
			Labels: map[string]string{
				"longhornvolume": v.Name,
			},
		},
		Spec: longhorn.EngineSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName:  v.Name,
				VolumeSize:  v.Spec.Size,
				Image:       TestEngineImage,
				DesireState: longhorn.InstanceStateStopped,
			},
			Frontend:                   longhorn.VolumeFrontendBlockDev,
			ReplicaAddressMap:          map[string]string{},
			UpgradedReplicaAddressMap:  map[string]string{},
			Active:                     true,
			RebuildConcurrentSyncLimit: 1,
		},
	}
}

func newEngineFrontendForVolume(v *longhorn.Volume, engineName, nodeID, currentEngineFrontendName string) *longhorn.EngineFrontend {
	ef := &longhorn.EngineFrontend{
		ObjectMeta: metav1.ObjectMeta{
			Name:      types.GenerateEngineFrontendNameForVolume(v.Name, currentEngineFrontendName),
			Namespace: TestNamespace,
			Labels:    types.GetVolumeLabels(v.Name),
		},
		Spec: longhorn.EngineFrontendSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName:  v.Name,
				VolumeSize:  v.Spec.Size,
				NodeID:      nodeID,
				Image:       v.Status.CurrentImage,
				DataEngine:  v.Spec.DataEngine,
				DesireState: longhorn.InstanceStateStopped,
			},
			Frontend:          v.Spec.Frontend,
			UblkQueueDepth:    v.Spec.UblkQueueDepth,
			UblkNumberOfQueue: v.Spec.UblkNumberOfQueue,
			EngineName:        engineName,
			DisableFrontend:   v.Status.FrontendDisabled,
		},
	}
	if currentEngineFrontendName == "" {
		ef.Spec.Active = true
	}
	return ef
}

func newReplicaForVolume(v *longhorn.Volume, e *longhorn.Engine, nodeID, diskID string) *longhorn.Replica {
	replicaName := v.Name + "-r-" + util.RandomID()
	return &longhorn.Replica{
		ObjectMeta: metav1.ObjectMeta{
			Name: replicaName,
			Labels: map[string]string{
				"longhornvolume":          v.Name,
				types.LonghornNodeKey:     nodeID,
				types.LonghornDiskUUIDKey: diskID,
			},
		},
		Spec: longhorn.ReplicaSpec{
			InstanceSpec: longhorn.InstanceSpec{
				NodeID:      nodeID,
				VolumeName:  v.Name,
				VolumeSize:  v.Spec.Size,
				Image:       TestEngineImage,
				DesireState: longhorn.InstanceStateStopped,
			},
			EngineName:        e.Name,
			DiskID:            diskID,
			DiskPath:          TestDefaultDataPath,
			DataDirectoryName: replicaName,
			Active:            true,
		},
	}
}

func newDaemonPod(phase corev1.PodPhase, name, namespace, nodeID, podIP string, mountpropagation *corev1.MountPropagationMode) *corev1.Pod {
	podStatus := corev1.ConditionFalse
	if phase == corev1.PodRunning {
		podStatus = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				"app": "longhorn-manager",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: nodeID,
			Containers: []corev1.Container{
				{
					Name:  "longhorn-manager",
					Image: TestEngineImage,
					VolumeMounts: []corev1.VolumeMount{
						{
							Name:             "longhorn",
							MountPath:        TestDefaultDataPath,
							MountPropagation: mountpropagation,
						},
					},
				},
			},
			ServiceAccountName: TestServiceAccount,
		},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{
				{
					Type:   corev1.PodReady,
					Status: podStatus,
				},
			},
			Phase: phase,
			PodIP: podIP,
		},
	}
}

func generateVolumeTestCaseTemplate() *VolumeTestCase {
	volume := newVolume(TestVolumeName, 2)
	engine := newEngineForVolume(volume)
	engineImage := newEngineImage(TestEngineImage, longhorn.EngineImageStateDeployed)
	replica1 := newReplicaForVolume(volume, engine, TestNode1, TestDiskID1)
	replica2 := newReplicaForVolume(volume, engine, TestNode2, TestDiskID1)
	node1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	engineImage.Status.NodeDeploymentMap[node1.Name] = true
	node2 := newNode(TestNode2, TestNamespace, false, longhorn.ConditionStatusTrue, "")
	engineImage.Status.NodeDeploymentMap[node2.Name] = true

	return &VolumeTestCase{
		volume: volume,
		engines: map[string]*longhorn.Engine{
			engine.Name: engine,
		},
		engineImage: engineImage,
		replicas: map[string]*longhorn.Replica{
			replica1.Name: replica1,
			replica2.Name: replica2,
		},
		nodes: []*longhorn.Node{
			node1,
			node2,
		},

		expectVolume:   nil,
		expectEngines:  map[string]*longhorn.Engine{},
		expectReplicas: map[string]*longhorn.Replica{},

		replicaReplenishmentWaitInterval: "0",
	}
}

func (tc *VolumeTestCase) copyCurrentToExpect() {
	tc.expectVolume = tc.volume.DeepCopy()
	for n, e := range tc.engines {
		tc.expectEngines[n] = e.DeepCopy()
	}
	for n, r := range tc.replicas {
		tc.expectReplicas[n] = r.DeepCopy()
	}
}

func (s *TestSuite) runTestCases(c *C, testCases map[string]*VolumeTestCase) {
	// testCases = map[string]*VolumeTestCase{}
	for name, tc := range testCases {
		var err error
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
		eIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
		rIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Replicas().Informer().GetIndexer()
		nIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer()
		biIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().BackingImages().Informer().GetIndexer()

		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
		knIndexer := informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer()
		sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()

		vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
		c.Assert(err, IsNil)

		// Need to create daemon pod for node
		daemon1 := newDaemonPod(corev1.PodRunning, TestDaemon1, TestNamespace, TestNode1, TestIP1, nil)
		p, err := kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), daemon1, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = pIndexer.Add(p)
		c.Assert(err, IsNil)
		daemon2 := newDaemonPod(corev1.PodRunning, TestDaemon2, TestNamespace, TestNode2, TestIP2, nil)
		p, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), daemon2, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = pIndexer.Add(p)
		c.Assert(err, IsNil)

		ei, err := lhClient.LonghornV1beta2().EngineImages(TestNamespace).Create(context.TODO(), tc.engineImage, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		eiIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineImages().Informer().GetIndexer()
		err = eiIndexer.Add(ei)
		c.Assert(err, IsNil)

		instanceManager1, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(
			context.TODO(),
			newInstanceManager(
				TestInstanceManagerName+"-"+TestNode1, longhorn.InstanceManagerStateRunning,
				TestOwnerID1, TestNode1, TestIP1,
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				longhorn.DataEngineTypeV1,
				TestInstanceManagerImage,
				false,
			),
			metav1.CreateOptions{},
		)
		c.Assert(err, IsNil)
		instanceManager2, err := lhClient.LonghornV1beta2().InstanceManagers(TestNamespace).Create(
			context.TODO(),
			newInstanceManager(
				TestInstanceManagerName+"-"+TestNode2, longhorn.InstanceManagerStateRunning,
				TestOwnerID2, TestNode2, TestIP1,
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				map[string]longhorn.InstanceProcess{},
				longhorn.DataEngineTypeV1,
				TestInstanceManagerImage,
				false,
			),
			metav1.CreateOptions{},
		)
		c.Assert(err, IsNil)
		imIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
		err = imIndexer.Add(instanceManager1)
		c.Assert(err, IsNil)
		err = imIndexer.Add(instanceManager2)
		c.Assert(err, IsNil)

		if tc.volume.Spec.FromBackup != "" {
			bName, bvName, _, err := backupstore.DecodeBackupURL(tc.volume.Spec.FromBackup)
			c.Assert(err, IsNil)

			backupVolume := &longhorn.BackupVolume{
				ObjectMeta: metav1.ObjectMeta{
					Name: bvName,
					Finalizers: []string{
						longhorn.SchemeGroupVersion.Group,
					},
					Labels: map[string]string{
						types.LonghornLabelBackupTarget: TestBackupTargetName,
						types.LonghornLabelBackupVolume: bvName,
					},
				},
				Spec: longhorn.BackupVolumeSpec{
					BackupTargetName: TestBackupTargetName,
					VolumeName:       bvName,
				},
				Status: longhorn.BackupVolumeStatus{
					LastBackupName: bName,
				},
			}

			bv, err := lhClient.LonghornV1beta2().BackupVolumes(TestNamespace).Create(context.TODO(), backupVolume, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			bvIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().BackupVolumes().Informer().GetIndexer()
			err = bvIndexer.Add(bv)
			c.Assert(err, IsNil)
		}

		// Set allow-volume-creation-with-degraded-availability setting
		if tc.allowVolumeCreationWithDegradedAvailability != "" {
			s := initSettingsNameValue(
				string(types.SettingNameAllowVolumeCreationWithDegradedAvailability),
				tc.allowVolumeCreationWithDegradedAvailability)
			setting, err :=
				lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), s, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Add(setting)
			c.Assert(err, IsNil)
		}
		// Set replica node soft anti-affinity setting
		if tc.replicaNodeSoftAntiAffinity != "" {
			s := initSettingsNameValue(
				string(types.SettingNameReplicaSoftAntiAffinity),
				tc.replicaNodeSoftAntiAffinity)
			setting, err :=
				lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), s, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Add(setting)
			c.Assert(err, IsNil)
		}
		// Set auto salvage setting
		if tc.volumeAutoSalvage != "" {
			s := initSettingsNameValue(
				string(types.SettingNameAutoSalvage),
				tc.volumeAutoSalvage)
			setting, err :=
				lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), s, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Add(setting)
			c.Assert(err, IsNil)
		}
		// Set New Replica Replenishment Wait Interval
		if tc.replicaReplenishmentWaitInterval != "" {
			s := initSettingsNameValue(
				string(types.SettingNameReplicaReplenishmentWaitInterval), tc.replicaReplenishmentWaitInterval)
			setting, err :=
				lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), s, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Add(setting)
			c.Assert(err, IsNil)
		}
		// Set Default Engine Image
		s := initSettingsNameValue(
			string(types.SettingNameDefaultEngineImage), TestEngineImage)
		setting, err :=
			lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), s, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(setting)
		c.Assert(err, IsNil)
		// Set Default Instance Manager Image
		s = initSettingsNameValue(
			string(types.SettingNameDefaultInstanceManagerImage), TestInstanceManagerImage)
		setting, err =
			lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), s, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = sIndexer.Add(setting)
		c.Assert(err, IsNil)

		// Optional: Set snapshot global setting if provided by test case
		if tc.snapshotGlobalSetting != nil {
			setting, err := lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), tc.snapshotGlobalSetting, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = sIndexer.Add(setting)
			c.Assert(err, IsNil)
		}
		if tc.backingImages != nil {
			for _, bi := range tc.backingImages {
				bi, err := lhClient.LonghornV1beta2().BackingImages(TestNamespace).Create(context.TODO(), bi, metav1.CreateOptions{})
				c.Assert(err, IsNil)
				err = biIndexer.Add(bi)
				c.Assert(err, IsNil)
			}
		}

		// need to create default node
		for _, node := range tc.nodes {
			n, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(), node, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			c.Assert(n, NotNil)
			err = nIndexer.Add(n)
			c.Assert(err, IsNil)

			knodeCondition := corev1.ConditionTrue

			condition := types.GetCondition(node.Status.Conditions, longhorn.NodeConditionTypeReady)
			if condition.Status != longhorn.ConditionStatusTrue {
				knodeCondition = corev1.ConditionFalse
			}
			knode := newKubernetesNode(node.Name, knodeCondition, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
			kn, err := kubeClient.CoreV1().Nodes().Create(context.TODO(), knode, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = knIndexer.Add(kn)
			c.Assert(err, IsNil)
		}

		// Need to put it into both fakeclientset and Indexer
		v, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), tc.volume, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		err = vIndexer.Add(v)
		c.Assert(err, IsNil)

		if tc.engines != nil {
			for _, e := range tc.engines {
				e, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), e, metav1.CreateOptions{})
				c.Assert(err, IsNil)
				err = eIndexer.Add(e)
				c.Assert(err, IsNil)
			}
		}

		if tc.replicas != nil {
			for _, r := range tc.replicas {
				r, err = lhClient.LonghornV1beta2().Replicas(TestNamespace).Create(context.TODO(), r, metav1.CreateOptions{})
				c.Assert(err, IsNil)
				err = rIndexer.Add(r)
				c.Assert(err, IsNil)
			}
		}

		err = vc.syncVolume(getKey(v, c))
		c.Assert(err, IsNil)

		retV, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), v.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(retV.Spec, DeepEquals, tc.expectVolume.Spec)
		// mask timestamps
		for ctype, condition := range retV.Status.Conditions {
			condition.LastTransitionTime = ""
			retV.Status.Conditions[ctype] = condition
		}
		c.Assert(retV.Status, DeepEquals, tc.expectVolume.Status)

		retEs, err := lhClient.LonghornV1beta2().Engines(TestNamespace).List(context.TODO(), metav1.ListOptions{LabelSelector: getVolumeLabelSelector(v.Name)})
		c.Assert(err, IsNil)
		for _, retE := range retEs.Items {
			if tc.engines == nil {
				// test creation, name would be different
				var expectEngine *longhorn.Engine
				for _, expectEngine = range tc.expectEngines {
					break
				}
				c.Assert(retE.Spec, DeepEquals, expectEngine.Spec)
				c.Assert(retE.Status, DeepEquals, expectEngine.Status)
			} else {
				c.Assert(retE.Spec, DeepEquals, tc.expectEngines[retE.Name].Spec)
				c.Assert(retE.Status, DeepEquals, tc.expectEngines[retE.Name].Status)
			}
		}

		retRs, err := lhClient.LonghornV1beta2().Replicas(TestNamespace).List(context.TODO(), metav1.ListOptions{LabelSelector: getVolumeLabelSelector(v.Name)})
		c.Assert(err, IsNil)
		for _, retR := range retRs.Items {
			if tc.replicas == nil {
				// test creation, name would be different
				var expectR *longhorn.Replica
				for _, expectR = range tc.expectReplicas {
					break
				}
				if expectR.Spec.NodeID != "" {
					// validate DataPath and NodeID of replica have been set in scheduler
					c.Assert(retR.Spec.NodeID, Not(Equals), "")
					c.Assert(retR.Spec.DiskID, Not(Equals), "")
					c.Assert(retR.Spec.DiskPath, Not(Equals), "")
					c.Assert(retR.Spec.DataDirectoryName, Not(Equals), "")
					c.Assert(retR.Spec.NodeID, Equals, TestNode1)
				} else {
					// not schedulable
					c.Assert(retR.Spec.NodeID, Equals, "")
					c.Assert(retR.Spec.DiskID, Equals, "")
					c.Assert(retR.Spec.DiskPath, Equals, "")
					c.Assert(retR.Spec.DataDirectoryName, Equals, "")
				}
				c.Assert(retR.Status, DeepEquals, expectR.Status)
			} else {
				c.Assert(retR.Spec, DeepEquals, tc.expectReplicas[retR.Name].Spec)
				c.Assert(retR.Status, DeepEquals, tc.expectReplicas[retR.Name].Status)
			}
		}
	}
}

// delayRecordingQueue records the items added with a delay instead of adding them.
type delayRecordingQueue struct {
	workqueue.TypedRateLimitingInterface[any]
	delayed map[any]time.Duration
}

func (q *delayRecordingQueue) AddAfter(item any, duration time.Duration) {
	q.delayed[item] = duration
}

func (s *TestSuite) TestReplicaAutoBalanceWithUnavailableManager(c *C) {
	const testNode3 = "test-node-name-3"

	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = false
	}()

	now, err := util.ParseTime(TestTimeNow)
	c.Assert(err, IsNil)
	recently := now.Add(-30 * time.Second).Format(time.RFC3339)
	atTolerance := now.Add(-AutoBalanceManagerUnavailableTolerance).Format(time.RFC3339)
	longAgo := now.Add(-AutoBalanceManagerUnavailableTolerance - time.Second).Format(time.RFC3339)

	testCases := []struct {
		name            string
		autoBalance     longhorn.ReplicaAutoBalance
		readyStatus     longhorn.ConditionStatus
		readyReason     string
		transitionTime  string
		replicaMode     longhorn.ReplicaMode
		replicaFailed   bool
		expectedReplica int
		expectedRequeue bool
	}{
		{
			name:            "all nodes ready, replicas are balanced",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusTrue,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 0,
		},
		{
			name:            "auto-balance disabled, the manager pod was down recently",
			autoBalance:     longhorn.ReplicaAutoBalanceDisabled,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodDown),
			transitionTime:  recently,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 0,
		},
		{
			name:            "least-effort waits while the manager pod was down recently",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodDown),
			transitionTime:  recently,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 0,
			expectedRequeue: true,
		},
		{
			name:            "best-effort waits while the manager pod was down recently",
			autoBalance:     longhorn.ReplicaAutoBalanceBestEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodDown),
			transitionTime:  recently,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 0,
			expectedRequeue: true,
		},
		{
			name:            "best-effort resumes auto-balance when the manager pod is down for longer than the tolerance",
			autoBalance:     longhorn.ReplicaAutoBalanceBestEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodDown),
			transitionTime:  longAgo,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 1,
		},
		{
			name:            "waits while the manager pod was missing recently",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodMissing),
			transitionTime:  recently,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 0,
			expectedRequeue: true,
		},
		{
			name:            "waits while the manager pod is down for exactly the tolerance",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodDown),
			transitionTime:  atTolerance,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 0,
			expectedRequeue: true,
		},
		{
			name:            "rebalances when the manager pod is down for longer than the tolerance",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodDown),
			transitionTime:  longAgo,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 1,
		},
		{
			name:            "rebalances when the Kubernetes node is not ready",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonKubernetesNodeNotReady),
			transitionTime:  recently,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 1,
		},
		{
			name:            "rebalances when the Kubernetes node has pressure",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonKubernetesNodePressure),
			transitionTime:  recently,
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 1,
		},
		{
			name:            "rebalances when the engine does not report the replica as RW",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodDown),
			transitionTime:  recently,
			replicaMode:     longhorn.ReplicaModeWO,
			expectedReplica: 1,
		},
		{
			name:            "replenishes a failed replica while the manager pod is down",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodDown),
			transitionTime:  recently,
			replicaMode:     longhorn.ReplicaModeERR,
			replicaFailed:   true,
			expectedReplica: 1,
		},
		{
			name:            "rebalances when the transition time cannot be parsed",
			autoBalance:     longhorn.ReplicaAutoBalanceLeastEffort,
			readyStatus:     longhorn.ConditionStatusFalse,
			readyReason:     string(longhorn.NodeConditionReasonManagerPodDown),
			transitionTime:  "",
			replicaMode:     longhorn.ReplicaModeRW,
			expectedReplica: 1,
		},
	}

	for _, tc := range testCases {
		fmt.Printf("testing %v\n", tc.name)

		volume := newVolume(TestVolumeName, 2)
		volume.Spec.ReplicaAutoBalance = tc.autoBalance
		volume.Status.State = longhorn.VolumeStateAttached
		volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
		volume.Status.CurrentImage = TestEngineImage

		engineImage := newEngineImage(TestEngineImage, longhorn.EngineImageStateDeployed)
		engineImage.Status.NodeDeploymentMap = map[string]bool{TestNode1: true, TestNode2: true, testNode3: true}

		engine := newEngineForVolume(volume)
		engine.Spec.NodeID = TestNode1
		engine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}

		replicas := map[string]*longhorn.Replica{}
		for _, nodeID := range []string{TestNode1, TestNode2} {
			replica := newReplicaForVolume(volume, engine, nodeID, TestDiskID1)
			replica.Spec.HealthyAt = TestTimeNow
			replica.Status.CurrentState = longhorn.InstanceStateRunning
			replicas[replica.Name] = replica
			engine.Status.ReplicaModeMap[replica.Name] = longhorn.ReplicaModeRW
			if nodeID == TestNode2 {
				engine.Status.ReplicaModeMap[replica.Name] = tc.replicaMode
				if tc.replicaFailed {
					replica.Spec.FailedAt = TestTimeNow
				}
			}
		}

		node2 := newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, "")
		node2.Status.Conditions = types.SetCondition(node2.Status.Conditions, longhorn.NodeConditionTypeReady, tc.readyStatus, tc.readyReason, "")
		for i := range node2.Status.Conditions {
			if node2.Status.Conditions[i].Type == longhorn.NodeConditionTypeReady {
				node2.Status.Conditions[i].LastTransitionTime = tc.transitionTime
			}
		}
		longhornNodes := []*longhorn.Node{
			newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
			node2,
			newNode(testNode3, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		}
		kubeNodes := []*corev1.Node{
			newKubernetesNode(TestNode1, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue),
			newKubernetesNode(TestNode2, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue),
			newKubernetesNode(testNode3, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue),
		}

		lhObjects := []runtime.Object{volume, engine, engineImage}
		for _, node := range longhornNodes {
			lhObjects = append(lhObjects, node)
		}
		for _, replica := range replicas {
			lhObjects = append(lhObjects, replica)
		}
		kubeObjects := []runtime.Object{}
		for _, node := range kubeNodes {
			kubeObjects = append(kubeObjects, node)
		}

		lhClient := lhfake.NewSimpleClientset(lhObjects...) // nolint: staticcheck
		kubeClient := fake.NewSimpleClientset(kubeObjects...)
		extensionsClient := apiextensionsfake.NewSimpleClientset()
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		for _, node := range longhornNodes {
			c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node), IsNil)
		}
		for _, node := range kubeNodes {
			c.Assert(informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer().Add(node), IsNil)
		}
		c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineImages().Informer().GetIndexer().Add(engineImage), IsNil)

		ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
		queue := &delayRecordingQueue{
			TypedRateLimitingInterface: workqueue.NewTypedRateLimitingQueue[any](workqueue.DefaultTypedControllerRateLimiter[any]()),
			delayed:                    map[any]time.Duration{},
		}
		vc := &VolumeController{
			baseController: newBaseControllerWithQueue("test-volume", logrus.StandardLogger(), queue),
			ds:             ds,
			eventRecorder:  record.NewFakeRecorder(10),
			scheduler:      scheduler.NewReplicaScheduler(ds),
			nowHandler:     getTestNow,
		}

		count, _ := vc.getReplenishReplicasCount(volume, replicas, engine)
		queue.ShutDown()
		c.Assert(count, Equals, tc.expectedReplica, Commentf("%v", tc.name))
		if tc.expectedRequeue {
			key, err := controller.KeyFunc(volume)
			c.Assert(err, IsNil)
			c.Assert(queue.delayed, DeepEquals, map[any]time.Duration{key: 30 * time.Second}, Commentf("%v", tc.name))
		} else {
			c.Assert(queue.delayed, HasLen, 0, Commentf("%v", tc.name))
		}
	}
}

func (s *TestSuite) TestReplicaAutoBalanceBestEffortZone(c *C) {
	const (
		zone1 = "zone-1"
		zone2 = "zone-2"
		zone3 = "zone-3"
	)
	zone1Nodes := []string{"zone-1-node-1", "zone-1-node-2", "zone-1-node-3", "zone-1-node-4"}
	zone2Nodes := []string{"zone-2-node-1", "zone-2-node-2", "zone-2-node-3", "zone-2-node-4"}
	zone3Nodes := []string{"zone-3-node-1", "zone-3-node-2"}
	engineNode := zone1Nodes[0]

	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = false
	}()

	testCases := []struct {
		name                  string
		numberOfReplicas      int
		replicaNodes          []string
		failedReplicaNodes    []string
		downNodes             []string
		nodeSelector          []string
		taggedNodes           []string
		diskSelector          []string
		diskTaggedNodes       []string
		secondDiskTaggedNodes []string
		withZone3             bool
		softAntiAffinity      bool
		topologyRegion        string
		nodeRegions           map[string]string
		expectedCount         int
		expectedAffinityIn    []string
	}{
		{
			name:               "3+1 adds a replica in the zone with fewer replicas",
			numberOfReplicas:   4,
			replicaNodes:       []string{zone1Nodes[0], zone1Nodes[1], zone1Nodes[2], zone2Nodes[0]},
			expectedCount:      1,
			expectedAffinityIn: zone2Nodes[1:],
		},
		{
			name:               "1+3 adds a replica in the engine zone when it has fewer replicas",
			numberOfReplicas:   4,
			replicaNodes:       []string{zone1Nodes[0], zone2Nodes[0], zone2Nodes[1], zone2Nodes[2]},
			expectedCount:      1,
			expectedAffinityIn: zone1Nodes[1:],
		},
		{
			name:             "2+2 is balanced",
			numberOfReplicas: 4,
			replicaNodes:     []string{zone1Nodes[0], zone1Nodes[1], zone2Nodes[0], zone2Nodes[1]},
			expectedCount:    0,
		},
		{
			name:             "2+1 is balanced",
			numberOfReplicas: 3,
			replicaNodes:     []string{zone1Nodes[0], zone1Nodes[1], zone2Nodes[0]},
			expectedCount:    0,
		},
		{
			name:               "3+1 reuses a failed replica when the target zone has no free node",
			numberOfReplicas:   4,
			replicaNodes:       []string{zone1Nodes[0], zone1Nodes[1], zone1Nodes[2], zone2Nodes[0]},
			failedReplicaNodes: zone2Nodes[1:],
			expectedCount:      1,
			expectedAffinityIn: zone2Nodes[1:],
		},
		{
			name:               "3+1 waits while the failed replicas in the target zone are not reusable",
			numberOfReplicas:   4,
			replicaNodes:       []string{zone1Nodes[0], zone1Nodes[1], zone1Nodes[2], zone2Nodes[0]},
			failedReplicaNodes: zone2Nodes[1:],
			downNodes:          zone2Nodes[1:],
			expectedCount:      0,
		},
		{
			name:               "3+1 only picks a target-zone node that matches the volume node selector",
			numberOfReplicas:   4,
			replicaNodes:       []string{zone1Nodes[0], zone1Nodes[1], zone1Nodes[2], zone2Nodes[0]},
			nodeSelector:       []string{"ssd"},
			taggedNodes:        []string{zone2Nodes[2]},
			expectedCount:      1,
			expectedAffinityIn: []string{zone2Nodes[2]},
		},
		{
			name:               "3+1+1 adds a replica in either of the tied smaller zones",
			numberOfReplicas:   5,
			replicaNodes:       []string{zone1Nodes[0], zone1Nodes[1], zone1Nodes[2], zone2Nodes[0], zone3Nodes[0]},
			withZone3:          true,
			expectedCount:      1,
			expectedAffinityIn: []string{zone2Nodes[1], zone2Nodes[2], zone2Nodes[3], zone3Nodes[1]},
		},
		{
			name:               "3+1 does not reuse a failed replica on the node that already runs one",
			numberOfReplicas:   4,
			replicaNodes:       []string{zone1Nodes[0], zone1Nodes[1], zone1Nodes[2], zone2Nodes[0]},
			failedReplicaNodes: []string{zone2Nodes[0]},
			downNodes:          zone2Nodes[1:],
			softAntiAffinity:   true,
			expectedCount:      0,
		},
		{
			name:               "3+1 does not reuse a failed replica outside the topology requirement",
			numberOfReplicas:   4,
			replicaNodes:       []string{zone1Nodes[0], zone1Nodes[1], zone1Nodes[2], zone2Nodes[0]},
			failedReplicaNodes: []string{zone2Nodes[1]},
			downNodes:          zone2Nodes[2:],
			topologyRegion:     "region-a",
			nodeRegions:        map[string]string{zone2Nodes[1]: "region-b"},
			expectedCount:      0,
		},
		{
			name:               "3+1 reuses a failed replica when the free target-zone nodes have no disk matching the disk selector",
			numberOfReplicas:   4,
			replicaNodes:       []string{zone1Nodes[0], zone1Nodes[1], zone1Nodes[2], zone2Nodes[0]},
			failedReplicaNodes: []string{zone2Nodes[1]},
			diskSelector:       []string{"ssd"},
			diskTaggedNodes:    append(append([]string{}, zone1Nodes...), zone2Nodes[0], zone2Nodes[1]),
			expectedCount:      1,
			expectedAffinityIn: []string{zone2Nodes[1]},
		},
		{
			name:                  "3+1 places a new replica on another disk of a node whose failed replica sits on a disk not matching the disk selector",
			numberOfReplicas:      4,
			replicaNodes:          []string{zone1Nodes[0], zone1Nodes[1], zone1Nodes[2], zone2Nodes[0]},
			failedReplicaNodes:    []string{zone2Nodes[1]},
			downNodes:             zone2Nodes[2:],
			softAntiAffinity:      true,
			diskSelector:          []string{"ssd"},
			diskTaggedNodes:       append(append([]string{}, zone1Nodes...), zone2Nodes[0]),
			secondDiskTaggedNodes: []string{zone2Nodes[1]},
			expectedCount:         1,
			expectedAffinityIn:    []string{zone2Nodes[1]},
		},
	}

	for _, tc := range testCases {
		fmt.Printf("testing %v\n", tc.name)

		volume := newVolume(TestVolumeName, tc.numberOfReplicas)
		volume.Spec.ReplicaAutoBalance = longhorn.ReplicaAutoBalanceBestEffort
		volume.Status.State = longhorn.VolumeStateAttached
		volume.Status.Robustness = longhorn.VolumeRobustnessHealthy
		volume.Status.CurrentImage = TestEngineImage
		volume.Spec.NodeSelector = tc.nodeSelector
		volume.Spec.DiskSelector = tc.diskSelector
		if tc.topologyRegion != "" {
			volume.Spec.TopologyRequirement = []longhorn.VolumeTopologyTerm{{Zone: zone2, Region: tc.topologyRegion}}
		}

		engineImage := newEngineImage(TestEngineImage, longhorn.EngineImageStateDeployed)
		engineImage.Status.NodeDeploymentMap = map[string]bool{}

		engine := newEngineForVolume(volume)
		engine.Spec.NodeID = engineNode
		engine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}

		replicas := map[string]*longhorn.Replica{}
		for _, nodeID := range tc.replicaNodes {
			replica := newReplicaForVolume(volume, engine, nodeID, TestDiskID1)
			replica.Spec.HealthyAt = TestTimeNow
			replica.Status.CurrentState = longhorn.InstanceStateRunning
			replicas[replica.Name] = replica
			engine.Status.ReplicaModeMap[replica.Name] = longhorn.ReplicaModeRW
		}
		for _, nodeID := range tc.failedReplicaNodes {
			replica := newReplicaForVolume(volume, engine, nodeID, TestDiskID1)
			replica.Spec.HealthyAt = TestTimeNow
			replica.Spec.FailedAt = TestTimeNow
			replica.Status.CurrentState = longhorn.InstanceStateStopped
			replicas[replica.Name] = replica
		}

		longhornNodes := []*longhorn.Node{}
		kubeNodes := []*corev1.Node{}
		instanceManagers := []*longhorn.InstanceManager{}
		zoneNodes := map[string][]string{zone1: zone1Nodes, zone2: zone2Nodes}
		if tc.withZone3 {
			zoneNodes[zone3] = zone3Nodes
		}
		for zone, nodeNames := range zoneNodes {
			for _, nodeName := range nodeNames {
				status := longhorn.ConditionStatusTrue
				if util.Contains(tc.downNodes, nodeName) {
					status = longhorn.ConditionStatusFalse
				}
				node := newNode(nodeName, TestNamespace, true, status, "")
				node.Status.Zone = zone
				node.Status.Region = tc.topologyRegion
				if region, ok := tc.nodeRegions[nodeName]; ok {
					node.Status.Region = region
				}
				if util.Contains(tc.taggedNodes, nodeName) {
					node.Spec.Tags = tc.nodeSelector
				}
				if util.Contains(tc.diskTaggedNodes, nodeName) {
					disk := node.Spec.Disks[TestDiskID1]
					disk.Tags = tc.diskSelector
					node.Spec.Disks[TestDiskID1] = disk
				}
				if util.Contains(tc.secondDiskTaggedNodes, nodeName) {
					disk := node.Spec.Disks[TestDiskID1]
					disk.Tags = tc.diskSelector
					node.Spec.Disks[TestDiskID2] = disk
					diskStatus := node.Status.DiskStatus[TestDiskID1].DeepCopy()
					diskStatus.DiskUUID = TestDiskID2
					node.Status.DiskStatus[TestDiskID2] = diskStatus
				}
				longhornNodes = append(longhornNodes, node)
				kubeNodes = append(kubeNodes, newKubernetesNode(nodeName, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue))
				engineImage.Status.NodeDeploymentMap[nodeName] = true
				instanceManagers = append(instanceManagers, newInstanceManager(TestInstanceManagerName+"-"+nodeName,
					longhorn.InstanceManagerStateRunning, nodeName, nodeName, TestIP1,
					map[string]longhorn.InstanceProcess{}, map[string]longhorn.InstanceProcess{}, map[string]longhorn.InstanceProcess{},
					longhorn.DataEngineTypeV1, TestInstanceManagerImage, false))
			}
		}
		settings := []*longhorn.Setting{
			initSettingsNameValue(string(types.SettingNameDefaultInstanceManagerImage), TestInstanceManagerImage),
		}
		if tc.softAntiAffinity {
			settings = append(settings, initSettingsNameValue(string(types.SettingNameReplicaSoftAntiAffinity), "true"))
		}
		for _, setting := range settings {
			setting.Namespace = TestNamespace
		}

		lhObjects := []runtime.Object{volume, engine, engineImage}
		for _, node := range longhornNodes {
			lhObjects = append(lhObjects, node)
		}
		for _, replica := range replicas {
			lhObjects = append(lhObjects, replica)
		}
		for _, im := range instanceManagers {
			lhObjects = append(lhObjects, im)
		}
		for _, setting := range settings {
			lhObjects = append(lhObjects, setting)
		}
		kubeObjects := []runtime.Object{}
		for _, node := range kubeNodes {
			kubeObjects = append(kubeObjects, node)
		}

		lhClient := lhfake.NewSimpleClientset(lhObjects...) // nolint: staticcheck
		kubeClient := fake.NewSimpleClientset(kubeObjects...)
		extensionsClient := apiextensionsfake.NewSimpleClientset()
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		for _, node := range longhornNodes {
			c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node), IsNil)
		}
		for _, node := range kubeNodes {
			c.Assert(informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer().Add(node), IsNil)
		}
		c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineImages().Informer().GetIndexer().Add(engineImage), IsNil)
		for _, im := range instanceManagers {
			c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer().Add(im), IsNil)
		}
		for _, setting := range settings {
			c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer().Add(setting), IsNil)
		}

		ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
		vc := &VolumeController{
			baseController: newBaseController("test-volume", logrus.StandardLogger()),
			ds:             ds,
			eventRecorder:  record.NewFakeRecorder(10),
			scheduler:      scheduler.NewReplicaScheduler(ds),
			nowHandler:     getTestNow,
		}

		// Map iteration order inside the counting code is random, so run the
		// same case several times to catch order-dependent results.
		for i := 0; i < 20; i++ {
			count, affinity := vc.getReplenishReplicasCount(volume, replicas, engine)
			c.Assert(count, Equals, tc.expectedCount, Commentf("%v", tc.name))
			if len(tc.expectedAffinityIn) == 0 {
				c.Assert(affinity, Equals, "", Commentf("%v", tc.name))
			} else {
				c.Assert(util.Contains(tc.expectedAffinityIn, affinity), Equals, true, Commentf("%v: affinity %v", tc.name, affinity))
			}
		}
	}
}

func (s *TestSuite) TestCleanupAutoBalancedReplicasWithUnavailableManager(c *C) {
	const (
		testNode3   = "test-node-name-3"
		testDiskID2 = "test-disk-id-2"
		testDiskID3 = "test-disk-id-3"
	)

	datastore.SkipListerCheck = true
	defer func() {
		datastore.SkipListerCheck = false
	}()

	now, err := util.ParseTime(TestTimeNow)
	c.Assert(err, IsNil)

	// Node 1 has the most replicas, so best-effort picks the extra replica
	// from it. Node 2 has two replicas on the same disk, which the fallback
	// getPreferredReplicaCandidatesForDeletion would pick instead. The manager
	// pod of node 3 is down within the tolerance, which must not change the
	// deletion candidate.
	volume := newVolume(TestVolumeName, 5)
	volume.Spec.DataEngine = longhorn.DataEngineTypeV2
	volume.Spec.ReplicaAutoBalance = longhorn.ReplicaAutoBalanceBestEffort
	volume.Status.State = longhorn.VolumeStateAttached
	volume.Status.Robustness = longhorn.VolumeRobustnessHealthy

	engine := newEngineForVolume(volume)
	engine.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{}

	replicas := map[string]*longhorn.Replica{}
	for _, placement := range []struct{ nodeID, diskID string }{
		{TestNode1, TestDiskID1}, {TestNode1, testDiskID2}, {TestNode1, testDiskID3},
		{TestNode2, TestDiskID1}, {TestNode2, TestDiskID1},
		{testNode3, TestDiskID1},
	} {
		replica := newReplicaForVolume(volume, engine, placement.nodeID, placement.diskID)
		replica.Namespace = TestNamespace
		replica.Spec.HealthyAt = TestTimeNow
		replica.Spec.LastHealthyAt = TestTimeNow
		replica.Status.CurrentState = longhorn.InstanceStateRunning
		replicas[replica.Name] = replica
		engine.Status.ReplicaModeMap[replica.Name] = longhorn.ReplicaModeRW
	}

	node3 := newNode(testNode3, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	node3.Status.Conditions = types.SetCondition(node3.Status.Conditions, longhorn.NodeConditionTypeReady,
		longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonManagerPodDown), "")
	for i := range node3.Status.Conditions {
		if node3.Status.Conditions[i].Type == longhorn.NodeConditionTypeReady {
			node3.Status.Conditions[i].LastTransitionTime = now.Add(-30 * time.Second).Format(time.RFC3339)
		}
	}
	node1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	for _, diskID := range []string{testDiskID2, testDiskID3} {
		node1.Spec.Disks[diskID] = node1.Spec.Disks[TestDiskID1]
		diskStatus := *node1.Status.DiskStatus[TestDiskID1]
		diskStatus.DiskUUID = diskID
		node1.Status.DiskStatus[diskID] = &diskStatus
	}
	longhornNodes := []*longhorn.Node{
		node1,
		newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, ""),
		node3,
	}

	kubeNodes := []*corev1.Node{}
	for _, name := range []string{TestNode1, TestNode2, testNode3} {
		node := newKubernetesNode(name, corev1.ConditionTrue, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionFalse, corev1.ConditionTrue)
		node.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-24 * time.Hour))
		kubeNodes = append(kubeNodes, node)
	}

	lhObjects := []runtime.Object{volume, engine}
	for _, node := range longhornNodes {
		lhObjects = append(lhObjects, node)
	}
	for _, replica := range replicas {
		lhObjects = append(lhObjects, replica)
	}
	kubeObjects := []runtime.Object{}
	for _, node := range kubeNodes {
		kubeObjects = append(kubeObjects, node)
	}

	lhClient := lhfake.NewSimpleClientset(lhObjects...) // nolint: staticcheck
	kubeClient := fake.NewSimpleClientset(kubeObjects...)
	extensionsClient := apiextensionsfake.NewSimpleClientset()
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	for _, node := range longhornNodes {
		c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Nodes().Informer().GetIndexer().Add(node), IsNil)
	}
	for _, node := range kubeNodes {
		c.Assert(informerFactories.KubeInformerFactory.Core().V1().Nodes().Informer().GetIndexer().Add(node), IsNil)
	}

	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	vc := &VolumeController{
		baseController: newBaseController("test-volume", logrus.StandardLogger()),
		ds:             ds,
		eventRecorder:  record.NewFakeRecorder(10),
		scheduler:      scheduler.NewReplicaScheduler(ds),
		nowHandler:     getTestNow,
	}

	cleaned, err := vc.cleanupAutoBalancedReplicas(volume, engine, replicas, replicas)
	c.Assert(err, IsNil)
	c.Assert(cleaned, Equals, true)

	counts := map[string]int{}
	for _, replica := range replicas {
		counts[replica.Spec.NodeID]++
	}
	c.Assert(counts[TestNode1], Equals, 2)
	c.Assert(counts[TestNode2], Equals, 2)
	c.Assert(counts[testNode3], Equals, 1)
}

// v2ImageSyncTest is an attached V2 volume with an engine, an engine frontend and
// three replicas, all on TestInstanceManagerImage. The default instance manager
// image and the instance manager are already TestExtraInstanceManagerImage, and
// instance manager automatic upgrade is enabled.
type v2ImageSyncTest struct {
	vc               *VolumeController
	allowAutoUpgrade bool
	client           *lhfake.Clientset
	informers        *util.InformerFactories
	volume           *longhorn.Volume
	engine           *longhorn.Engine
	engineFrontend   *longhorn.EngineFrontend
	replicas         []*longhorn.Replica
	im               *longhorn.InstanceManager
	pod              *corev1.Pod
}

func newV2ImageSyncTest(c *C) *v2ImageSyncTest {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informers := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informers, TestOwnerID1)
	c.Assert(err, IsNil)

	v := newVolume(TestVolumeName, 3)
	v.Namespace = TestNamespace
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.Image = TestInstanceManagerImage
	v.Status.CurrentImage = TestInstanceManagerImage
	v.Status.State = longhorn.VolumeStateAttached

	im := newInstanceManager("im", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, TestIP1,
		nil, nil, nil, longhorn.DataEngineTypeV2, TestExtraInstanceManagerImage, false)
	pod := newPod(&corev1.PodStatus{Phase: corev1.PodRunning, PodIP: TestIP1}, im.Name, TestNamespace, TestNode1)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "instance-manager", Image: im.Spec.Image, Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}

	e := newEngineForVolume(v)
	e.Spec.DataEngine = v.Spec.DataEngine
	e.Spec.Image = TestInstanceManagerImage
	e.Status.CurrentImage = TestInstanceManagerImage
	e.Status.CurrentState = longhorn.InstanceStateRunning
	ef := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	ef.Spec.Image = TestInstanceManagerImage
	ef.Status.CurrentImage = TestInstanceManagerImage
	ef.Status.CurrentState = longhorn.InstanceStateRunning

	f := &v2ImageSyncTest{vc: vc, allowAutoUpgrade: true, client: lhClient, informers: informers, volume: v, engine: e, engineFrontend: ef, im: im, pod: pod}
	for _, node := range []string{TestNode1, TestNode2, "test-node-3"} {
		r := newReplicaForVolume(v, e, node, TestDiskID1)
		r.Spec.DataEngine = v.Spec.DataEngine
		r.Spec.Image = TestInstanceManagerImage
		r.Status.CurrentImage = TestInstanceManagerImage
		r.Status.CurrentState = longhorn.InstanceStateRunning
		f.replicas = append(f.replicas, r)
	}
	return f
}

// seed stores the instance manager settings, the volume, the instance manager and
// its Pod for the controller to read.
func (f *v2ImageSyncTest) seed(c *C) {
	lh := f.informers.LhInformerFactory.Longhorn().V1beta2()
	setting := newSetting(string(types.SettingNameDefaultInstanceManagerImage), TestExtraInstanceManagerImage)
	c.Assert(lh.Settings().Informer().GetIndexer().Add(setting), IsNil)
	setting = newSetting(string(types.SettingNameAllowInstanceManagerAutomaticUpgrade),
		fmt.Sprintf(`{"%v":"%v"}`, longhorn.DataEngineTypeV2, f.allowAutoUpgrade))
	c.Assert(lh.Settings().Informer().GetIndexer().Add(setting), IsNil)
	c.Assert(f.client.Tracker().Add(f.volume.DeepCopy()), IsNil)
	c.Assert(lh.Volumes().Informer().GetIndexer().Add(f.volume.DeepCopy()), IsNil)
	c.Assert(lh.InstanceManagers().Informer().GetIndexer().Add(f.im), IsNil)
	c.Assert(f.informers.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer().Add(f.pod), IsNil)
}

func (f *v2ImageSyncTest) sync(c *C) bool {
	es := map[string]*longhorn.Engine{f.engine.Name: f.engine}
	efs := map[string]*longhorn.EngineFrontend{f.engineFrontend.Name: f.engineFrontend}
	rs := map[string]*longhorn.Replica{}
	for _, r := range f.replicas {
		rs[r.Name] = r
	}
	updated, err := f.vc.syncV2VolumeImage(f.volume, es, rs, efs)
	c.Assert(err, IsNil)
	return updated
}

func (s *TestSuite) TestSyncV2VolumeImageUpdatesSpecFirst(c *C) {
	for name, isEC := range map[string]bool{"V2 volume": false, "EC volume is excluded": true} {
		c.Log(name)
		f := newV2ImageSyncTest(c)
		if isEC {
			f.volume.Spec.DataLayout.Type = longhorn.VolumeDataLayoutTypeSharded
		}
		f.seed(c)
		c.Assert(f.sync(c), Equals, !isEC)

		// Only volume.spec.image is persisted first, and the rest follows on the next reconciliation.
		stored, err := f.client.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), f.volume.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		expectedImage := TestExtraInstanceManagerImage
		if isEC {
			expectedImage = TestInstanceManagerImage
		}
		c.Assert(stored.Spec.Image, Equals, expectedImage)
		c.Assert(stored.Status.CurrentImage, Equals, TestInstanceManagerImage)
		c.Assert(f.engine.Spec.Image, Equals, TestInstanceManagerImage)
	}
}

func (s *TestSuite) TestSyncV2VolumeImageWithoutAutomaticUpgrade(c *C) {
	tests := map[string]struct {
		mutate      func(f *v2ImageSyncTest)
		expectSpec  string
		expectStore bool
	}{
		"instances still run the old image": {
			expectSpec: TestInstanceManagerImage,
		},
		"instances run the default image after the offline upgrade": {
			mutate: func(f *v2ImageSyncTest) {
				f.engine.Status.CurrentImage = TestExtraInstanceManagerImage
				f.engineFrontend.Status.CurrentImage = TestExtraInstanceManagerImage
				for _, r := range f.replicas {
					r.Status.CurrentImage = TestExtraInstanceManagerImage
				}
			},
			expectSpec:  TestExtraInstanceManagerImage,
			expectStore: true,
		},
		"disabled in the middle of an upgrade": {
			mutate: func(f *v2ImageSyncTest) {
				f.volume.Spec.Image = TestExtraInstanceManagerImage
				f.replicas[0].Status.CurrentImage = TestExtraInstanceManagerImage
			},
			expectSpec:  TestInstanceManagerImage,
			expectStore: true,
		},
	}
	for name, tt := range tests {
		c.Log(name)
		f := newV2ImageSyncTest(c)
		f.allowAutoUpgrade = false
		if tt.mutate != nil {
			tt.mutate(f)
		}
		f.seed(c)
		c.Assert(f.sync(c), Equals, tt.expectStore)

		stored, err := f.client.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), f.volume.Name, metav1.GetOptions{})
		c.Assert(err, IsNil)
		c.Assert(stored.Spec.Image, Equals, tt.expectSpec)
	}
}

func (s *TestSuite) TestSyncV2VolumeImageFollowsRunningImage(c *C) {
	tests := map[string]struct {
		mutate       func(f *v2ImageSyncTest)
		expectStatus string
	}{
		"all serving instances run the new image": {
			expectStatus: TestExtraInstanceManagerImage,
		},
		"replica still runs the old image": {
			mutate:       func(f *v2ImageSyncTest) { f.replicas[2].Status.CurrentImage = TestInstanceManagerImage },
			expectStatus: TestInstanceManagerImage,
		},
		"deleting replica still runs the old image": {
			mutate: func(f *v2ImageSyncTest) {
				f.replicas[2].DeletionTimestamp = &metav1.Time{Time: time.Now()}
				f.replicas[2].Status.CurrentImage = TestInstanceManagerImage
			},
			expectStatus: TestInstanceManagerImage,
		},
		"stopped deleting replica is ignored": {
			mutate: func(f *v2ImageSyncTest) {
				f.replicas[2].DeletionTimestamp = &metav1.Time{Time: time.Now()}
				f.replicas[2].Status.CurrentImage = ""
				f.replicas[2].Status.CurrentState = longhorn.InstanceStateStopped
			},
			expectStatus: TestExtraInstanceManagerImage,
		},
		"deleting engine frontend still runs the old image": {
			mutate: func(f *v2ImageSyncTest) {
				f.engineFrontend.DeletionTimestamp = &metav1.Time{Time: time.Now()}
				f.engineFrontend.Status.CurrentImage = TestInstanceManagerImage
			},
			expectStatus: TestInstanceManagerImage,
		},
		"newly started replica without a confirmed image": {
			mutate:       func(f *v2ImageSyncTest) { f.replicas[2].Status.CurrentImage = "" },
			expectStatus: TestInstanceManagerImage,
		},
		"detached volume keeps the last running image": {
			mutate: func(f *v2ImageSyncTest) {
				f.engine.Status.CurrentState = longhorn.InstanceStateStopped
				f.engineFrontend.Status.CurrentState = longhorn.InstanceStateStopped
				for _, r := range f.replicas {
					r.Status.CurrentState = longhorn.InstanceStateStopped
				}
			},
			expectStatus: TestInstanceManagerImage,
		},
	}
	for name, tt := range tests {
		c.Log(name)
		f := newV2ImageSyncTest(c)
		f.volume.Spec.Image = TestExtraInstanceManagerImage
		f.engine.Status.CurrentImage = TestExtraInstanceManagerImage
		f.engineFrontend.Status.CurrentImage = TestExtraInstanceManagerImage
		for _, r := range f.replicas {
			r.Status.CurrentImage = TestExtraInstanceManagerImage
		}
		if tt.mutate != nil {
			tt.mutate(f)
		}
		f.seed(c)
		c.Assert(f.sync(c), Equals, false)

		// Instance specs follow volume.spec.image, and volume.status.currentImage follows the instances.
		c.Assert(f.engine.Spec.Image, Equals, TestExtraInstanceManagerImage)
		c.Assert(f.engineFrontend.Spec.Image, Equals, TestExtraInstanceManagerImage)
		for _, r := range f.replicas {
			c.Assert(r.Spec.Image, Equals, TestExtraInstanceManagerImage)
		}
		c.Assert(f.volume.Status.CurrentImage, Equals, tt.expectStatus)
		c.Assert(isV1VolumeUpgrading(f.volume), Equals, false)
	}
}

// A local volume is excluded: the automatic-upgrade setting it would read has
// no local key, so syncing a new local volume used to fail.
func (s *TestSuite) TestLocalVolumeSyncV2Image(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)

	setting := newSetting(string(types.SettingNameDefaultInstanceManagerImage), TestInstanceManagerImage)
	setting, err = lhClient.LonghornV1beta2().Settings(TestNamespace).Create(context.TODO(), setting, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer().Add(setting), IsNil)

	// A new volume: the mutator set spec.image, status.currentImage is still empty.
	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeLocal
	v.Spec.Image = TestInstanceManagerImage
	_, err = vc.syncV2VolumeImage(v, nil, nil, nil)
	c.Assert(err, IsNil)
}

func TestReconcileShareManagerStateReportsEndpointNetwork(t *testing.T) {
	const networkStatus = `[
		{"name": "kube-system/rwx-net-a", "interface": "lhnet2", "ips": ["192.168.1.175"]},
		{"name": "kube-system/rwx-net-b", "interface": "lhnet2", "ips": ["192.168.2.175"]}
	]`

	testCases := []struct {
		name                    string
		volumeNetwork           string
		globalNetwork           string
		notRWX                  bool
		shareManagerState       longhorn.ShareManagerState
		podWithoutNetworkStatus bool
		settingNotApplied       bool
		podRequestedNetwork     string
		podNetworksAnnotation   string
		noPod                   bool
		podNotReady             bool

		expectedNetwork string
		expectedStatus  longhorn.ConditionStatus // empty means the condition is absent
		expectedReason  string
	}{
		{
			name:              "volume network, running pod with an IP on it",
			volumeNetwork:     "kube-system/rwx-net-a",
			shareManagerState: longhorn.ShareManagerStateRunning,
			expectedNetwork:   "kube-system/rwx-net-a",
			expectedStatus:    longhorn.ConditionStatusTrue,
		},
		{
			name:                    "volume network, running pod without an IP on it",
			volumeNetwork:           "kube-system/rwx-net-a",
			shareManagerState:       longhorn.ShareManagerStateRunning,
			podWithoutNetworkStatus: true,
			expectedNetwork:         "kube-system/rwx-net-a",
			expectedStatus:          longhorn.ConditionStatusFalse,
			expectedReason:          longhorn.VolumeConditionReasonNetworkAttachmentFailed,
		},
		{
			name:              "volume network, running pod that is not ready",
			volumeNetwork:     "kube-system/rwx-net-a",
			shareManagerState: longhorn.ShareManagerStateRunning,
			podNotReady:       true,
			expectedNetwork:   "kube-system/rwx-net-a",
			expectedStatus:    longhorn.ConditionStatusFalse,
			expectedReason:    longhorn.VolumeConditionReasonShareManagerNotRunning,
		},
		{
			name:              "volume network, starting share manager",
			volumeNetwork:     "kube-system/rwx-net-a",
			shareManagerState: longhorn.ShareManagerStateStarting,
			expectedNetwork:   "kube-system/rwx-net-a",
			expectedStatus:    longhorn.ConditionStatusFalse,
			expectedReason:    longhorn.VolumeConditionReasonShareManagerNotRunning,
		},
		{
			name:              "volume network, stopped share manager",
			volumeNetwork:     "kube-system/rwx-net-a",
			shareManagerState: longhorn.ShareManagerStateStopped,
			expectedNetwork:   "kube-system/rwx-net-a",
			expectedStatus:    longhorn.ConditionStatusUnknown,
		},
		{
			name:              "volume network, running share manager, no pod",
			volumeNetwork:     "kube-system/rwx-net-a",
			shareManagerState: longhorn.ShareManagerStateRunning,
			noPod:             true,
			expectedNetwork:   "kube-system/rwx-net-a",
			expectedStatus:    longhorn.ConditionStatusUnknown,
		},
		{
			name:              "global network, running pod with an IP on it",
			globalNetwork:     "kube-system/rwx-net-b",
			shareManagerState: longhorn.ShareManagerStateRunning,
			expectedNetwork:   "kube-system/rwx-net-b",
			expectedStatus:    longhorn.ConditionStatusTrue,
		},
		{
			name:                "global network, setting not applied, pod on the previous network",
			globalNetwork:       "kube-system/rwx-net-b",
			settingNotApplied:   true,
			podRequestedNetwork: "kube-system/rwx-net-a",
			shareManagerState:   longhorn.ShareManagerStateRunning,
			expectedNetwork:     "kube-system/rwx-net-a",
			expectedStatus:      longhorn.ConditionStatusUnknown,
			expectedReason:      longhorn.VolumeConditionReasonEndpointNetworkSettingNotApplied,
		},
		{
			name:                "global network, setting not applied, pod already on the new network",
			globalNetwork:       "kube-system/rwx-net-b",
			settingNotApplied:   true,
			podRequestedNetwork: "kube-system/rwx-net-b",
			shareManagerState:   longhorn.ShareManagerStateRunning,
			expectedNetwork:     "kube-system/rwx-net-b",
			expectedStatus:      longhorn.ConditionStatusUnknown,
			expectedReason:      longhorn.VolumeConditionReasonEndpointNetworkSettingNotApplied,
		},
		{
			name:              "global network, setting not applied, pod on the cluster network",
			globalNetwork:     "kube-system/rwx-net-b",
			settingNotApplied: true,
			shareManagerState: longhorn.ShareManagerStateRunning,
			expectedStatus:    longhorn.ConditionStatusUnknown,
			expectedReason:    longhorn.VolumeConditionReasonEndpointNetworkSettingNotApplied,
		},
		{
			name:                "global network cleared, setting not applied, pod on the previous network",
			settingNotApplied:   true,
			podRequestedNetwork: "kube-system/rwx-net-a",
			shareManagerState:   longhorn.ShareManagerStateRunning,
			expectedNetwork:     "kube-system/rwx-net-a",
			expectedStatus:      longhorn.ConditionStatusUnknown,
			expectedReason:      longhorn.VolumeConditionReasonEndpointNetworkSettingNotApplied,
		},
		{
			name:                  "global network, setting not applied, pod annotation malformed",
			globalNetwork:         "kube-system/rwx-net-b",
			settingNotApplied:     true,
			podNetworksAnnotation: "not-json",
			shareManagerState:     longhorn.ShareManagerStateRunning,
			expectedNetwork:       "kube-system/rwx-net-b",
			expectedStatus:        longhorn.ConditionStatusUnknown,
			expectedReason:        longhorn.VolumeConditionReasonEndpointNetworkSettingNotApplied,
		},
		{
			name:              "global network, setting not applied, no pod",
			globalNetwork:     "kube-system/rwx-net-b",
			settingNotApplied: true,
			noPod:             true,
			shareManagerState: longhorn.ShareManagerStateStopped,
			expectedNetwork:   "kube-system/rwx-net-b",
			expectedStatus:    longhorn.ConditionStatusUnknown,
			expectedReason:    longhorn.VolumeConditionReasonEndpointNetworkSettingNotApplied,
		},
		{
			name:              "volume network, setting not applied",
			volumeNetwork:     "kube-system/rwx-net-a",
			globalNetwork:     "kube-system/rwx-net-b",
			settingNotApplied: true,
			shareManagerState: longhorn.ShareManagerStateRunning,
			expectedNetwork:   "kube-system/rwx-net-a",
			expectedStatus:    longhorn.ConditionStatusTrue,
		},
		{
			name:              "no network",
			shareManagerState: longhorn.ShareManagerStateRunning,
		},
		{
			name:          "not an RWX volume",
			globalNetwork: "kube-system/rwx-net-b",
			notRWX:        true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ds, kubeClient, informerFactories := newEndpointNetworkTestDataStore(t, tc.volumeNetwork, tc.globalNetwork)
			if tc.settingNotApplied {
				setting := newSetting(string(types.SettingNameEndpointNetworkForRWXVolume), tc.globalNetwork)
				settingIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
				require.NoError(t, settingIndexer.Update(setting))
			}
			vc, err := NewVolumeController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, TestNamespace, TestOwnerID1,
				TestShareManagerImage, util.NewAtomicCounter())
			require.NoError(t, err)

			if !tc.notRWX {
				sm := &longhorn.ShareManager{
					ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace},
					Spec:       longhorn.ShareManagerSpec{Image: TestShareManagerImage},
					Status:     longhorn.ShareManagerStatus{State: tc.shareManagerState},
				}
				smIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().ShareManagers().Informer().GetIndexer()
				require.NoError(t, smIndexer.Add(sm))
			}

			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        types.GetShareManagerPodNameFromShareManagerName(TestVolumeName),
					Namespace:   TestNamespace,
					Annotations: map[string]string{},
				},
				Status: corev1.PodStatus{
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			}
			if tc.podNotReady {
				pod.Status.Conditions = nil
			}
			if !tc.podWithoutNetworkStatus {
				pod.Annotations[string(types.CNIAnnotationNetworkStatus)] = networkStatus
			}
			if tc.podRequestedNetwork != "" {
				pod.Annotations[string(types.CNIAnnotationNetworks)] = types.CreateCniAnnotation(types.CniNetwork{
					Name:      tc.podRequestedNetwork,
					Interface: types.EndpointNetworkInterface,
				})
			}
			if tc.podNetworksAnnotation != "" {
				pod.Annotations[string(types.CNIAnnotationNetworks)] = tc.podNetworksAnnotation
			}
			if !tc.noPod {
				require.NoError(t, informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer().Add(pod))
			}

			volume, err := ds.GetVolume(TestVolumeName)
			require.NoError(t, err)
			if tc.notRWX {
				volume.Spec.AccessMode = longhorn.AccessModeReadWriteOnce
			}
			// Leftovers from when the volume used an endpoint network.
			volume.Status.EndpointNetwork = "kube-system/rwx-net-c"
			volume.Status.Conditions = types.SetCondition(volume.Status.Conditions,
				longhorn.VolumeConditionTypeEndpointNetworkReady, longhorn.ConditionStatusTrue, "", "")

			require.NoError(t, vc.ReconcileShareManagerState(volume))

			require.Equal(t, tc.expectedNetwork, volume.Status.EndpointNetwork)

			conditions := map[string]longhorn.Condition{}
			for _, condition := range volume.Status.Conditions {
				conditions[condition.Type] = condition
			}
			condition, exists := conditions[longhorn.VolumeConditionTypeEndpointNetworkReady]
			if tc.expectedStatus == "" {
				require.False(t, exists)
				return
			}
			require.True(t, exists)
			require.Equal(t, tc.expectedStatus, condition.Status)
			require.Equal(t, tc.expectedReason, condition.Reason)
		})
	}
}

func addInitiatorOnlyInstanceManagerForTest(c *C, informerFactories *util.InformerFactories, state longhorn.InstanceManagerState) *longhorn.InstanceManager {
	im := newInstanceManager(TestInstanceManagerName, state, TestOwnerID1, TestNode1, TestIP1,
		nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	im.Spec.DataEngineSpec.V2.InitiatorOnly = true
	im.Status.DataEngineStatus.V2.InitiatorOnly = true
	c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer().Add(im), IsNil)
	return im
}

func newVolumeWithAwaitingEngineFrontend(c *C, imState longhorn.InstanceManagerState, nodeDown bool) (*VolumeController, *util.InformerFactories, *longhorn.Volume, *longhorn.Engine, *longhorn.Replica, *longhorn.EngineFrontend) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	vc, err := newTestVolumeController(lhClient, kubeClient, extensionsClient, informerFactories, TestOwnerID1)
	c.Assert(err, IsNil)
	lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()

	node1 := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	if nodeDown {
		node1 = newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusFalse, string(longhorn.NodeConditionReasonKubernetesNodeNotReady))
	}
	c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(node1), IsNil)
	c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(newNode(TestNode2, TestNamespace, true, longhorn.ConditionStatusTrue, "")), IsNil)

	v := newVolume(TestVolumeName, 1)
	v.Spec.DataEngine = longhorn.DataEngineTypeV2
	v.Spec.NodeID = TestNode1
	v.Spec.EngineNodeID = TestNode2
	v.Status.CurrentNodeID = TestNode1
	v.Status.State = longhorn.VolumeStateAttached
	v.Status.Robustness = longhorn.VolumeRobustnessHealthy

	e := newEngineForVolume(v)
	e.Spec.DataEngine = longhorn.DataEngineTypeV2
	e.Spec.NodeID = TestNode2
	e.Spec.DesireState = longhorn.InstanceStateRunning
	e.Status.CurrentState = longhorn.InstanceStateRunning

	r := newReplicaForVolume(v, e, TestNode2, TestDiskID1)
	r.Spec.DataEngine = longhorn.DataEngineTypeV2
	r.Spec.DesireState = longhorn.InstanceStateRunning
	r.Status.CurrentState = longhorn.InstanceStateRunning
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{r.Name: longhorn.ReplicaModeRW}

	im := addInitiatorOnlyInstanceManagerForTest(c, informerFactories, imState)
	ef := newEngineFrontendForVolume(v, e.Name, TestNode1, "")
	ef.Spec.DesireState = longhorn.InstanceStateRunning
	ef.Status.CurrentState = longhorn.InstanceStateUnknown
	ef.Status.Started = true
	ef.Status.InstanceManagerName = im.Name
	if !nodeDown {
		ef.Status.Conditions = types.SetCondition(ef.Status.Conditions, longhorn.InstanceConditionTypeWaitingForInstanceManager, longhorn.ConditionStatusTrue, "", "")
	}
	c.Assert(lhInformers.EngineFrontends().Informer().GetIndexer().Add(ef), IsNil)
	return vc, informerFactories, v, e, r, ef
}

func (s *TestSuite) TestProcessEngineSwitchoverWaitsForInitiatorOnlyInstanceManager(c *C) {
	vc, _, _, v, currentEngine, migrationEngine, replica, ef, informerFactories := setupSwitchoverTestInfraWithInformers(c)
	im := addInitiatorOnlyInstanceManagerForTest(c, informerFactories, longhorn.InstanceManagerStateStarting)

	ef.Spec.DesireState = longhorn.InstanceStateRunning
	ef.Status.CurrentState = longhorn.InstanceStateUnknown
	ef.Status.Started = true
	ef.Status.InstanceManagerName = im.Name
	ef.Status.Conditions = types.SetCondition(ef.Status.Conditions, longhorn.InstanceConditionTypeWaitingForInstanceManager, longhorn.ConditionStatusTrue, "", "")
	ef.Status.TargetIP = migrationEngine.Status.StorageIP
	ef.Status.TargetPort = migrationEngine.Status.Port

	es := map[string]*longhorn.Engine{currentEngine.Name: currentEngine, migrationEngine.Name: migrationEngine}
	rs := map[string]*longhorn.Replica{replica.Name: replica}
	efs := map[string]*longhorn.EngineFrontend{ef.Name: ef}

	c.Assert(vc.processEngineSwitchover(v, es, rs, efs), IsNil)
	c.Assert(v.Status.SwitchoverState, Not(Equals), longhorn.VolumeSwitchoverStateReverting)
	c.Assert(es[migrationEngine.Name], NotNil)
	c.Assert(ef.Spec.TargetIP, Equals, migrationEngine.Status.StorageIP)
}

func (s *TestSuite) TestAwaitingInitiatorOnlyEngineFrontendStillFailsErroredReplica(c *C) {
	vc, _, v, e, r, _ := newVolumeWithAwaitingEngineFrontend(c, longhorn.InstanceManagerStateStarting, false)
	e.Status.ReplicaModeMap = map[string]longhorn.ReplicaMode{r.Name: longhorn.ReplicaModeERR}

	err := vc.ReconcileEngineReplicaState(v, map[string]*longhorn.Engine{e.Name: e}, map[string]*longhorn.Replica{r.Name: r})
	c.Assert(err, IsNil)
	c.Assert(r.Spec.FailedAt, Not(Equals), "")
}

func (s *TestSuite) TestUnknownEngineFrontendOfDownNodeKeepsRobustness(c *C) {
	for _, nodeDown := range []bool{true, false} {
		imState := longhorn.InstanceManagerStateStarting
		expected := longhorn.VolumeRobustnessUnknown
		if nodeDown {
			imState = longhorn.InstanceManagerStateUnknown
			expected = longhorn.VolumeRobustnessHealthy
		}
		vc, _, v, e, r, _ := newVolumeWithAwaitingEngineFrontend(c, imState, nodeDown)

		err := vc.ReconcileEngineReplicaState(v, map[string]*longhorn.Engine{e.Name: e}, map[string]*longhorn.Replica{r.Name: r})
		c.Assert(err, IsNil)
		c.Assert(v.Status.Robustness, Equals, expected, Commentf("node down %v", nodeDown))
	}
}

func (s *TestSuite) TestAwaitingInitiatorOnlyEngineFrontendJudgementKeepsCache(c *C) {
	vc, informerFactories, v, _, _, ef := newVolumeWithAwaitingEngineFrontend(c, longhorn.InstanceManagerStateStarting, false)
	efIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().EngineFrontends().Informer().GetIndexer()
	inactive := ef.DeepCopy()
	inactive.Spec.Active = false
	c.Assert(efIndexer.Update(inactive), IsNil)

	_, _ = vc.isEngineFrontendAwaitingInitiatorOnlyInstanceManager(v, nil)
	obj, exists, err := efIndexer.GetByKey(TestNamespace + "/" + ef.Name)
	c.Assert(err, IsNil)
	c.Assert(exists, Equals, true)
	c.Assert(obj.(*longhorn.EngineFrontend).Spec.Active, Equals, false)
}

func (s *TestSuite) TestProcessEngineSwitchoverLeavesEnginesWhileAwaitingInitiatorOnlyInstanceManager(c *C) {
	for _, engineNodeReturned := range []bool{false, true} {
		c.Logf("testing engine node returned %v", engineNodeReturned)
		vc, lhClient, _, v, currentEngine, migrationEngine, replica, ef, informerFactories := setupSwitchoverTestInfraWithInformers(c)
		im := addInitiatorOnlyInstanceManagerForTest(c, informerFactories, longhorn.InstanceManagerStateStarting)
		ef.Spec.DesireState = longhorn.InstanceStateRunning
		ef.Status.CurrentState = longhorn.InstanceStateUnknown
		ef.Status.Started = true
		ef.Status.InstanceManagerName = im.Name
		ef.Status.Conditions = types.SetCondition(ef.Status.Conditions, longhorn.InstanceConditionTypeWaitingForInstanceManager, longhorn.ConditionStatusTrue, "", "")
		// The data path already moved to the migration engine; the status target moves at promotion.
		ef.Status.SwitchoverPhase = longhorn.EngineFrontendSwitchoverPhaseSwitching
		ef.Status.TargetIP = currentEngine.Status.StorageIP
		ef.Status.TargetPort = currentEngine.Status.Port
		if engineNodeReturned {
			v.Spec.EngineNodeID = v.Status.CurrentEngineNodeID
			created, err := lhClient.LonghornV1beta2().Engines(TestNamespace).Create(context.TODO(), migrationEngine, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			migrationEngine = created
		} else {
			// A replica failed meanwhile, so the migration replica set no longer matches.
			v.Status.Robustness = longhorn.VolumeRobustnessDegraded
			migrationEngine.Spec.ReplicaAddressMap["failed-replica"] = "10.0.0.11:10000"
		}

		es := map[string]*longhorn.Engine{currentEngine.Name: currentEngine, migrationEngine.Name: migrationEngine}
		c.Assert(vc.processEngineSwitchover(v, es, map[string]*longhorn.Replica{replica.Name: replica}, map[string]*longhorn.EngineFrontend{ef.Name: ef}), IsNil)
		c.Assert(es[migrationEngine.Name], NotNil)
		c.Assert(migrationEngine.Spec.DesireState, Equals, longhorn.InstanceStateRunning)
	}
}
