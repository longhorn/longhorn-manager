package controller

import (
	"context"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/kubernetes/fake"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubecontroller "k8s.io/kubernetes/pkg/controller"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/scheduler"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func TestOfflineRebuildWaitsForStrictLocalPlacement(t *testing.T) {
	for _, tt := range []struct {
		name         string
		locality     longhorn.DataLocality
		state        longhorn.VolumeState
		placed       bool
		existingNode string
		wantNode     string
	}{
		{name: "first attach", locality: longhorn.DataLocalityStrictLocal, state: longhorn.VolumeStateDetached},
		{name: "first attach already requested by rebuild", locality: longhorn.DataLocalityStrictLocal, state: longhorn.VolumeStateAttaching, existingNode: TestNode1},
		{name: "placed volume attaching", locality: longhorn.DataLocalityStrictLocal, state: longhorn.VolumeStateAttaching, placed: true, existingNode: TestNode2, wantNode: TestNode2},
		{name: "replicated volume", locality: longhorn.DataLocalityDisabled, state: longhorn.VolumeStateDetached, wantNode: TestNode1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			previousSkip := datastore.SkipListerCheck
			datastore.SkipListerCheck = true
			t.Cleanup(func() { datastore.SkipListerCheck = previousSkip })

			volume := newVolume(TestVolumeName, 1)
			volume.Namespace = TestNamespace
			volume.Spec.DataLocality = tt.locality
			volume.Spec.OfflineRebuilding = longhorn.VolumeOfflineRebuildingEnabled
			volume.Spec.NodeSelector = []string{"ssd"}
			volume.Spec.DiskSelector = []string{"ssd"}
			volume.Status.State = tt.state
			volume.Status.OwnerID = TestNode1
			volume.Status.CurrentImage = volume.Spec.Image
			if tt.locality == longhorn.DataLocalityDisabled {
				volume.Spec.NumberOfReplicas = 2
			}
			volume.Spec.NodeID = tt.existingNode
			engine := newEngineForVolume(volume)
			replica := newReplicaForVolume(volume, engine, "", "")
			replica.Namespace = TestNamespace
			// The replica controller may claim an unscheduled replica before placement.
			replica.Status.OwnerID = TestNode1
			if tt.placed {
				replica.Spec.NodeID = TestNode2
				replica.Status.OwnerID = TestNode2
				replica.Spec.DiskID = TestDiskID2
			}
			va := newVolumeAttachment(volume.Name)
			va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{}
			ticketID := longhorn.GetAttachmentTicketID(longhorn.AttacherTypeVolumeRebuildingController, volume.Name)
			if tt.existingNode != "" {
				createOrUpdateAttachmentTicket(va, ticketID, tt.existingNode, longhorn.AnyValue, longhorn.AttacherTypeVolumeRebuildingController)
			}

			kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
			lhClient := lhfake.NewSimpleClientset(volume, va)          // nolint: staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
			factories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, kubecontroller.NoResyncPeriodFunc())
			informers := factories.LhInformerFactory.Longhorn().V1beta2()
			ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, factories)
			vbc := &VolumeRebuildingController{
				baseController: newBaseController("test-volume-rebuilding", logrus.StandardLogger()),
				namespace:      TestNamespace,
				controllerID:   TestNode1,
				ds:             ds,
				scheduler:      scheduler.NewReplicaScheduler(ds),
			}
			t.Cleanup(vbc.queue.ShutDown)
			require.NoError(t, informers.Volumes().Informer().GetIndexer().Add(volume))
			require.NoError(t, informers.VolumeAttachments().Informer().GetIndexer().Add(va))
			require.NoError(t, informers.Engines().Informer().GetIndexer().Add(engine))
			require.NoError(t, informers.Replicas().Informer().GetIndexer().Add(replica))

			setting := newSetting(string(types.SettingNameDefaultInstanceManagerImage), TestInstanceManagerImage)
			require.NoError(t, informers.Settings().Informer().GetIndexer().Add(setting))
			image := newEngineImage(TestEngineImage, longhorn.EngineImageStateDeployed)
			image.Namespace = TestNamespace
			image.Status.NodeDeploymentMap[TestNode2] = true
			require.NoError(t, informers.EngineImages().Informer().GetIndexer().Add(image))
			for _, nodeName := range []string{TestNode1, TestNode2} {
				node := newNode(nodeName, TestNamespace, true, longhorn.ConditionStatusTrue, "")
				if nodeName == TestNode2 {
					node.Spec.Tags = []string{"ssd"}
					disk := node.Spec.Disks[TestDiskID1]
					disk.Tags = []string{"ssd"}
					node.Spec.Disks[TestDiskID1] = disk
					node.Status.DiskStatus[TestDiskID1].DiskUUID = TestDiskID2
				}
				require.NoError(t, informers.Nodes().Informer().GetIndexer().Add(node))
				im := newInstanceManager("instance-manager-"+nodeName, longhorn.InstanceManagerStateRunning,
					nodeName, nodeName, "10.0.0.1", nil, nil, nil, volume.Spec.DataEngine, TestInstanceManagerImage, false)
				require.NoError(t, informers.InstanceManagers().Informer().GetIndexer().Add(im))
			}

			// With strict locality, the node in the attachment ticket also pins replica placement.
			if tt.locality == longhorn.DataLocalityStrictLocal && tt.state == longhorn.VolumeStateDetached {
				replicas := map[string]*longhorn.Replica{replica.Name: replica}
				ownerDisks, _ := vbc.scheduler.FindDiskCandidates(newReplicaCR(volume, engine, TestNode1), replicas, volume)
				require.Empty(t, ownerDisks)
				eligibleDisks, _ := vbc.scheduler.FindDiskCandidates(newReplicaCR(volume, engine, TestNode2), replicas, volume)
				require.Contains(t, eligibleDisks, TestDiskID2)
			}

			require.NoError(t, vbc.syncHandler(TestNamespace+"/"+volume.Name))
			actual, err := lhClient.LonghornV1beta2().VolumeAttachments(TestNamespace).Get(context.Background(), va.Name, metav1.GetOptions{})
			require.NoError(t, err)
			ticket, exists := actual.Spec.AttachmentTickets[ticketID]
			if tt.wantNode != "" {
				require.True(t, exists)
				require.Equal(t, tt.wantNode, ticket.NodeID)
			} else {
				require.False(t, exists, "unexpected rebuild ticket: %+v", ticket)
			}
		})
	}
}
