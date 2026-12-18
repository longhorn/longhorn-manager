package controller

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	"k8s.io/kubernetes/pkg/controller"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fake "k8s.io/client-go/kubernetes/fake"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func (s *TestSuite) TestSyncBackingImageDataSourceCondition(c *C) {
	type testCase struct {
		name             string
		fileTransferred  bool
		unrecoverable    bool
		noDiskForRestart bool
		sourceType       longhorn.BackingImageDataSourceType
		state            longhorn.BackingImageState
		message          string
		expectedStatus   longhorn.ConditionStatus
		expectedReason   string
		expectedMessage  string
	}
	cases := []testCase{
		{
			name:            "failed download reports the data source state",
			state:           longhorn.BackingImageStateFailed,
			message:         "download failed",
			expectedStatus:  longhorn.ConditionStatusTrue,
			expectedReason:  longhorn.BackingImageConditionReasonDataSource,
			expectedMessage: "backing image data source is failed",
		},
		{
			name:            "failed and cleaned up without a message reports the state",
			state:           longhorn.BackingImageStateFailedAndCleanUp,
			expectedStatus:  longhorn.ConditionStatusTrue,
			expectedReason:  longhorn.BackingImageConditionReasonDataSource,
			expectedMessage: "backing image data source is failed-and-cleanup",
		},
		{
			name:           "retry in progress clears the condition",
			state:          longhorn.BackingImageStateInProgress,
			expectedStatus: longhorn.ConditionStatusFalse,
		},
		{
			name:           "recreated pod with empty state clears the condition",
			state:          "",
			expectedStatus: longhorn.ConditionStatusFalse,
		},
		{
			name:            "transferred file clears the condition",
			fileTransferred: true,
			state:           longhorn.BackingImageStateFailed,
			expectedStatus:  longhorn.ConditionStatusFalse,
		},
		{
			name:            "unrecoverable non-download after all copies lost sets Failed",
			fileTransferred: true,
			unrecoverable:   true,
			sourceType:      longhorn.BackingImageDataSourceTypeUpload,
			state:           longhorn.BackingImageStateFailed,
			expectedStatus:  longhorn.ConditionStatusTrue,
			expectedReason:  longhorn.BackingImageConditionReasonDataSource,
			expectedMessage: "all existing files became unavailable and data source type upload does not support restarting",
		},
		{
			name:             "no schedulable disk for download restart sets Failed",
			fileTransferred:  true,
			noDiskForRestart: true,
			state:            longhorn.BackingImageStateReady,
			expectedStatus:   longhorn.ConditionStatusTrue,
			expectedReason:   longhorn.BackingImageConditionReasonNoAvailableDisk,
			expectedMessage:  "all existing files became unavailable and there is no schedulable v1 disk without an existing copy to re-download the backing image",
		},
	}
	for _, tc := range cases {
		bi := &longhorn.BackingImage{}
		bids := &longhorn.BackingImageDataSource{
			Spec: longhorn.BackingImageDataSourceSpec{
				FileTransferred: tc.fileTransferred,
				SourceType:      tc.sourceType,
			},
			Status: longhorn.BackingImageDataSourceStatus{
				CurrentState: tc.state,
				Message:      tc.message,
			},
		}
		syncBackingImageDataSourceCondition(bi, bids, tc.unrecoverable, tc.noDiskForRestart)
		cond := types.GetCondition(bi.Status.Conditions, longhorn.BackingImageConditionTypeFailed)
		c.Assert(cond.Status, Equals, tc.expectedStatus, Commentf(tc.name))
		c.Assert(cond.Reason, Equals, tc.expectedReason, Commentf(tc.name))
		c.Assert(cond.Message, Equals, tc.expectedMessage, Commentf(tc.name))
	}
}

func (s *TestSuite) TestSyncBackingImageDataSourceConditionRecovers(c *C) {
	bi := &longhorn.BackingImage{}
	bids := &longhorn.BackingImageDataSource{
		Status: longhorn.BackingImageDataSourceStatus{
			CurrentState: longhorn.BackingImageStateFailed,
			Message:      "download failed",
		},
	}
	syncBackingImageDataSourceCondition(bi, bids, false, false)
	failed := types.GetCondition(bi.Status.Conditions, longhorn.BackingImageConditionTypeFailed)
	c.Assert(failed.Status, Equals, longhorn.ConditionStatusTrue)
	// A retry in flight must not flip the condition.
	for _, state := range []longhorn.BackingImageState{"", longhorn.BackingImageStatePending, longhorn.BackingImageStateStarting, longhorn.BackingImageStateInProgress} {
		bids.Status.CurrentState = state
		syncBackingImageDataSourceCondition(bi, bids, false, false)
		c.Assert(types.GetCondition(bi.Status.Conditions, longhorn.BackingImageConditionTypeFailed), DeepEquals, failed)
	}
	bids.Spec.FileTransferred = true
	syncBackingImageDataSourceCondition(bi, bids, false, false)
	c.Assert(types.GetCondition(bi.Status.Conditions, longhorn.BackingImageConditionTypeFailed).Status, Equals, longhorn.ConditionStatusFalse)
}

// When every copy of a download backing image has failed, the data source is restarted on a
// schedulable v1 disk that does not hold a copy yet. If there is no such disk, the reconcile
// must not fail: the data source stays unchanged and the Failed condition reports NoAvailableDisk,
// then clears once a spare disk becomes available. Unexpected datastore errors must still be returned.
func (s *TestSuite) TestHandleBackingImageDataSourceRestartDownload(c *C) {
	previousSkipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() { datastore.SkipListerCheck = previousSkipListerCheck }()

	const (
		biName = "bi-restart-download"
		biUUID = "bi-uuid"
	)

	newController := func() (*BackingImageController, *lhfake.Clientset, *util.InformerFactories) {
		kube := fake.NewClientset()
		lh := lhfake.NewSimpleClientset() // nolint: staticcheck
		factories := util.NewInformerFactories(TestNamespace, kube, lh, controller.NoResyncPeriodFunc())
		ds := datastore.NewDataStoreForGlobal(TestNamespace, lh, kube, apiextensionsfake.NewClientset(), factories)
		bic := &BackingImageController{
			baseController: newBaseController("test-bi-restart-download", logrus.StandardLogger()),
			namespace:      TestNamespace,
			controllerID:   TestNode1,
			ds:             ds,
		}
		return bic, lh, factories
	}

	newFailedDownloadBI := func() (*longhorn.BackingImage, *longhorn.BackingImageDataSource) {
		failedAt := util.TimestampAfterDuration(-time.Hour)
		bi := &longhorn.BackingImage{
			ObjectMeta: metav1.ObjectMeta{Name: biName, Namespace: TestNamespace},
			Spec: longhorn.BackingImageSpec{
				SourceType: longhorn.BackingImageDataSourceTypeDownload,
				DataEngine: longhorn.DataEngineTypeV2,
				DiskFileSpecMap: map[string]*longhorn.BackingImageDiskFileSpec{
					TestDiskID1: {},
				},
			},
			Status: longhorn.BackingImageStatus{
				UUID:              biUUID,
				V2FirstCopyDisk:   "v2-disk-1",
				V2FirstCopyStatus: longhorn.BackingImageStateFailed,
				DiskFileStatusMap: map[string]*longhorn.BackingImageDiskFileStatus{
					TestDiskID1: {State: longhorn.BackingImageStateFailed, LastStateTransitionTime: failedAt},
				},
			},
		}
		bids := &longhorn.BackingImageDataSource{
			ObjectMeta: metav1.ObjectMeta{Name: biName, Namespace: TestNamespace},
			Spec: longhorn.BackingImageDataSourceSpec{
				UUID: biUUID, NodeID: TestNode1, DiskUUID: TestDiskID1, DiskPath: TestDefaultDataPath,
				SourceType: longhorn.BackingImageDataSourceTypeDownload, FileTransferred: true,
			},
			Status: longhorn.BackingImageDataSourceStatus{
				CurrentState: longhorn.BackingImageStateReady,
			},
		}
		return bi, bids
	}

	// Case 1: no spare disk -> idempotent repeat sync -> recovers when a spare disk is added.
	bic, lh, factories := newController()
	defer bic.queue.ShutDown()
	lhInformers := factories.LhInformerFactory.Longhorn().V1beta2()

	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(node), IsNil)

	bi, bids := newFailedDownloadBI()
	bids, err := lh.LonghornV1beta2().BackingImageDataSources(TestNamespace).Create(context.TODO(), bids, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(lhInformers.BackingImageDataSources().Informer().GetIndexer().Add(bids), IsNil)

	c.Assert(bic.handleBackingImageDataSource(bi), IsNil)
	updated, err := lh.LonghornV1beta2().BackingImageDataSources(TestNamespace).Get(context.TODO(), biName, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updated.Spec.FileTransferred, Equals, true)
	c.Assert(updated.Spec.DiskUUID, Equals, TestDiskID1)
	c.Assert(bi.Status.V2FirstCopyDisk, Equals, "v2-disk-1")
	c.Assert(bi.Status.V2FirstCopyStatus, Equals, longhorn.BackingImageStateFailed)

	cond := types.GetCondition(bi.Status.Conditions, longhorn.BackingImageConditionTypeFailed)
	c.Assert(cond.Status, Equals, longhorn.ConditionStatusTrue)
	c.Assert(cond.Reason, Equals, longhorn.BackingImageConditionReasonNoAvailableDisk)

	// Re-reconciling with no spare disk must preserve LastTransitionTime.
	const seededTransitionTime = "2026-01-01T00:00:00Z"
	seeded := false
	for i := range bi.Status.Conditions {
		if bi.Status.Conditions[i].Type == longhorn.BackingImageConditionTypeFailed {
			bi.Status.Conditions[i].LastTransitionTime = seededTransitionTime
			seeded = true
		}
	}
	c.Assert(seeded, Equals, true)
	c.Assert(bic.handleBackingImageDataSource(bi), IsNil)
	cond = types.GetCondition(bi.Status.Conditions, longhorn.BackingImageConditionTypeFailed)
	c.Assert(cond.Status, Equals, longhorn.ConditionStatusTrue)
	c.Assert(cond.Reason, Equals, longhorn.BackingImageConditionReasonNoAvailableDisk)
	c.Assert(cond.LastTransitionTime, Equals, seededTransitionTime)

	// Adding a spare ready v1 disk restarts the download and clears NoAvailableDisk.
	spareNode := node.DeepCopy()
	spareDisk := spareNode.Spec.Disks[TestDiskID1]
	spareDisk.Path = "/var/lib/longhorn-2/"
	spareNode.Spec.Disks[TestDiskID2] = spareDisk
	spareStatus := spareNode.Status.DiskStatus[TestDiskID1].DeepCopy()
	spareStatus.DiskUUID = TestDiskID2
	spareStatus.DiskPath = spareDisk.Path
	spareNode.Status.DiskStatus[TestDiskID2] = spareStatus
	c.Assert(lhInformers.Nodes().Informer().GetIndexer().Update(spareNode), IsNil)

	c.Assert(bic.handleBackingImageDataSource(bi), IsNil)
	updated, err = lh.LonghornV1beta2().BackingImageDataSources(TestNamespace).Get(context.TODO(), biName, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(updated.Spec.FileTransferred, Equals, false)
	c.Assert(updated.Spec.DiskUUID, Equals, TestDiskID2)
	c.Assert(updated.Spec.NodeID, Equals, TestNode1)
	c.Assert(bi.Status.V2FirstCopyDisk, Equals, "")
	c.Assert(bi.Status.V2FirstCopyStatus, Equals, longhorn.BackingImageStatePending)

	cond = types.GetCondition(bi.Status.Conditions, longhorn.BackingImageConditionTypeFailed)
	c.Assert(cond.Status, Equals, longhorn.ConditionStatusFalse)
	c.Assert(cond.Reason, Equals, "")
	c.Assert(cond.Message, Equals, "")

	// Case 2: unexpected datastore errors must be returned rather than reported as NoAvailableDisk.
	bicErr, lhErr, factoriesErr := newController()
	defer bicErr.queue.ShutDown()
	lhInformersErr := factoriesErr.LhInformerFactory.Longhorn().V1beta2()
	c.Assert(lhInformersErr.Nodes().Informer().GetIndexer().Add(node.DeepCopy()), IsNil)
	c.Assert(lhInformersErr.Settings().Informer().GetIndexer().Add(
		newSetting(string(types.SettingNameAllowEmptyNodeSelectorVolume), "invalid-bool"),
	), IsNil)

	biErr, bidsErr := newFailedDownloadBI()
	bidsErr, err = lhErr.LonghornV1beta2().BackingImageDataSources(TestNamespace).Create(context.TODO(), bidsErr, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(lhInformersErr.BackingImageDataSources().Informer().GetIndexer().Add(bidsErr), IsNil)

	c.Assert(bicErr.handleBackingImageDataSource(biErr), ErrorMatches, ".*allow-empty-node-selector-volume.*")
	condErr := types.GetCondition(biErr.Status.Conditions, longhorn.BackingImageConditionTypeFailed)
	c.Assert(condErr.Status, Not(Equals), longhorn.ConditionStatusTrue)
}
