package controller

import (
	"context"
	"fmt"
	"net"
	"strings"

	"github.com/sirupsen/logrus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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

	imrpc "github.com/longhorn/types/pkg/generated/imrpc"
	spdkrpc "github.com/longhorn/types/pkg/generated/spdkrpc"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

// ShardGroupControllerSuite covers the syncProcess paths that do not require
// mocking the InstanceManager gRPC client. These are the readiness-gate guards
// and Status-management helpers - the points where we want strong guarantees
// against accidental "no-shards-yet but provision anyway" regressions.
//
// RPC-issuing paths (provision, refresh, teardown) are exercised by the
// integration test suite in longhorn-tests, not here.
type ShardGroupControllerSuite struct {
	kubeClient       *fake.Clientset
	lhClient         *lhfake.Clientset
	extensionsClient *apiextensionsfake.Clientset

	informerFactories *util.InformerFactories

	lhShardGroupIndexer cache.Indexer
	lhShardIndexer      cache.Indexer
	lhVolumeIndexer     cache.Indexer

	controller *ShardGroupController
}

var _ = Suite(&ShardGroupControllerSuite{})

func (s *ShardGroupControllerSuite) SetUpTest(c *C) {
	s.kubeClient = fake.NewSimpleClientset()                    // nolint: staticcheck
	s.lhClient = lhfake.NewSimpleClientset()                    // nolint: staticcheck
	s.extensionsClient = apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	s.informerFactories = util.NewInformerFactories(TestNamespace, s.kubeClient, s.lhClient, controller.NoResyncPeriodFunc())

	s.lhShardGroupIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().ShardGroups().Informer().GetIndexer()
	s.lhShardIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().Shards().Informer().GetIndexer()
	s.lhVolumeIndexer = s.informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()

	var err error
	s.controller, err = newTestShardGroupController(s.lhClient, s.kubeClient, s.extensionsClient, s.informerFactories, TestNode1)
	c.Assert(err, IsNil)
}

func newTestShardGroupController(lhClient *lhfake.Clientset, kubeClient *fake.Clientset, extensionsClient *apiextensionsfake.Clientset,
	informerFactories *util.InformerFactories, controllerID string) (*ShardGroupController, error) {

	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	logger := logrus.StandardLogger()
	c, err := NewShardGroupController(logger, ds, scheme.Scheme, kubeClient, controllerID, TestNamespace)
	if err != nil {
		return nil, err
	}

	c.eventRecorder = record.NewFakeRecorder(eventRecorderBufferSize)
	for index := range c.cacheSyncs {
		c.cacheSyncs[index] = alwaysReady
	}
	return c, nil
}

func newTestShardGroup(name string, k, m int, nodeID string) *longhorn.ShardGroup {
	return &longhorn.ShardGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: TestNamespace,
		},
		Spec: longhorn.ShardGroupSpec{
			VolumeName:   name,
			DataChunks:   k,
			ParityChunks: m,
			StripSizeKB:  64,
			NodeID:       nodeID,
		},
	}
}

// TestSyncProcessNoOpWhenNodeIDEmpty verifies that syncProcess is a no-op
// before the Volume controller has bound the ShardGroup to a node. This
// guards against accidental InstanceCreate calls in the freshly-created
// detached state.
func (s *ShardGroupControllerSuite) TestSyncProcessNoOpWhenNodeIDEmpty(c *C) {
	sg := newTestShardGroup("vol-no-node", 4, 2, "")
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(s.lhShardGroupIndexer.Add(created), IsNil)

	rctx := &sgReconcileCtx{
		shardGroup: created,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	c.Assert(s.controller.syncProcess(rctx), IsNil)
	c.Assert(created.Status.ProcessState, Equals, longhorn.InstanceState(""))
	c.Assert(created.Status.StorageIP, Equals, "")
}

// TestSyncProcessNoOpWhenAddressMapIncomplete verifies the readiness gate's
// first leg: even with Spec.NodeID set, syncProcess must not provision the
// ShardGroup process until ECShardAddressMap has all k+m entries. This guards
// against the "stale address from a stopped SPDK process" regression.
func (s *ShardGroupControllerSuite) TestSyncProcessNoOpWhenAddressMapIncomplete(c *C) {
	sg := newTestShardGroup("vol-incomplete-map", 4, 2, TestNode1)
	// Only 5 entries; expected k+m = 6.
	sg.Status.ECShardAddressMap = map[string]string{
		"0": "10.0.0.10:20011",
		"1": "10.0.0.11:20011",
		"2": "10.0.0.12:20011",
		"3": "10.0.0.13:20011",
		"4": "10.0.0.14:20011",
	}
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(s.lhShardGroupIndexer.Add(created), IsNil)

	rctx := &sgReconcileCtx{
		shardGroup: created,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	c.Assert(s.controller.syncProcess(rctx), IsNil)
	c.Assert(created.Status.ProcessState, Equals, longhorn.InstanceState(""))
}

// TestSyncProcessNoOpWhenShardNotNormal verifies the readiness gate's second
// leg: even with all k+m address entries present, syncProcess must not
// provision when any Shard CR is not in ShardStateNormal. Address presence
// alone is not a liveness signal - Status.StorageIP/Port can persist across
// SPDK restarts after the IM has re-allocated the port.
func (s *ShardGroupControllerSuite) TestSyncProcessNoOpWhenShardNotNormal(c *C) {
	sg := newTestShardGroup("vol-shard-not-normal", 2, 1, TestNode1)
	sg.Status.ECShardAddressMap = map[string]string{
		"0": "10.0.0.10:20011",
		"1": "10.0.0.11:20011",
		"2": "10.0.0.12:20011",
	}
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(s.lhShardGroupIndexer.Add(created), IsNil)

	// Two normal shards, one in Failed state.
	shards := map[string]*longhorn.Shard{
		"vol-shard-not-normal-0": {Status: longhorn.ShardStatus{State: longhorn.ShardStateNormal}},
		"vol-shard-not-normal-1": {Status: longhorn.ShardStatus{State: longhorn.ShardStateNormal}},
		"vol-shard-not-normal-2": {Status: longhorn.ShardStatus{State: longhorn.ShardStateFailed}},
	}

	rctx := &sgReconcileCtx{
		shardGroup: created,
		shards:     shards,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	c.Assert(s.controller.syncProcess(rctx), IsNil)
	c.Assert(created.Status.ProcessState, Equals, longhorn.InstanceState(""))
}

// TestClearShardGroupProcessStatusPreservesLvstoreIdentity verifies the helper used after
// teardown / re-bind correctly resets all process-state Status fields. Stale
// IP/Port/NQN values surviving past teardown would mislead the volume
// controller's EC readiness check into thinking the process is still up.
// LvstoreUUID and HeadLvolUUID are deliberately
// preserved across teardown - they identify the persistent on-disk lvstore
// living encoded across the shards, and the next reconcile reads them to
// drive salvage=true on re-provision.
func (s *ShardGroupControllerSuite) TestClearShardGroupProcessStatusPreservesLvstoreIdentity(c *C) {
	sg := newTestShardGroup("vol-clear", 2, 1, TestNode1)
	sg.Status.InstanceManagerName = "old-im"
	sg.Status.StorageIP = "10.0.0.99"
	sg.Status.Port = 20100
	sg.Status.NQN = "nqn.longhorn:shardgroup-vol-clear"
	sg.Status.LvstoreUUID = "deadbeef"
	sg.Status.HeadLvolUUID = "cafebabe"
	sg.Status.ProcessState = longhorn.InstanceStateRunning

	rctx := &sgReconcileCtx{
		shardGroup: sg,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	s.controller.clearShardGroupProcessStatus(rctx)

	// Runtime fields cleared.
	c.Assert(sg.Status.InstanceManagerName, Equals, "")
	c.Assert(sg.Status.StorageIP, Equals, "")
	c.Assert(sg.Status.Port, Equals, int32(0))
	c.Assert(sg.Status.NQN, Equals, "")
	c.Assert(sg.Status.ProcessState, Equals, longhorn.InstanceState(""))

	// Persistent lvstore identity preserved - the lvstore lives on the
	// encoded shards and survives any IM/process teardown.
	c.Assert(sg.Status.LvstoreUUID, Equals, "deadbeef")
	c.Assert(sg.Status.HeadLvolUUID, Equals, "cafebabe")
}

// TestClearShardGroupProcessStatusZerosIntentionalDeleteSlots verifies the
// defensive clear of ShardGroup.Status.IntentionalDeleteSlots on process
// teardown / re-bind. Without this, a stale bypass entry from a pre-rebind
// force-fail would erroneously skip the debounce on an unintentional failure
// targeting the same slot index after the rebind.
func (s *ShardGroupControllerSuite) TestClearShardGroupProcessStatusZerosIntentionalDeleteSlots(c *C) {
	sg := newTestShardGroup("vol-clear-intent", 2, 1, TestNode1)
	sg.Status.IntentionalDeleteSlots = []int{1, 2}
	sg.Status.ProcessState = longhorn.InstanceStateRunning

	rctx := &sgReconcileCtx{
		shardGroup: sg,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	s.controller.clearShardGroupProcessStatus(rctx)

	c.Assert(sg.Status.IntentionalDeleteSlots, IsNil)
}

// fakeForceFailClient is a minimal SPDKServiceClient stub for forceFailIfIntentional
// tests. Embedding the interface satisfies the type without implementing every
// method; only ShardGroupShardForceFail is overridden, and any unexpected method
// call would panic on the nil embedded interface - which is the intended fail-loud
// behavior for tests that should not exercise other RPCs.
type fakeForceFailClient struct {
	spdkrpc.SPDKServiceClient

	called   int
	lastReq  *spdkrpc.ShardGroupShardForceFailRequest
	respCode codes.Code // codes.OK means success
}

func (f *fakeForceFailClient) ShardGroupShardForceFail(ctx context.Context, in *spdkrpc.ShardGroupShardForceFailRequest, opts ...grpc.CallOption) (*spdkrpc.ShardGroupShardForceFailResponse, error) {
	f.called++
	f.lastReq = in
	if f.respCode != codes.OK {
		return nil, status.Error(f.respCode, "fake error")
	}
	return &spdkrpc.ShardGroupShardForceFailResponse{
		SlotState: spdkrpc.EcSlotState_EC_SLOT_STATE_FAILED,
	}, nil
}

func newTestShard(sg *longhorn.ShardGroup, slotIndex int, state longhorn.ShardState) *longhorn.Shard {
	return &longhorn.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name:      newShardName(sg.Name, slotIndex),
			Namespace: TestNamespace,
		},
		Spec: longhorn.ShardSpec{
			ShardGroupName: sg.Name,
			SlotIndex:      slotIndex,
		},
		Status: longhorn.ShardStatus{
			State: state,
		},
	}
}

func newShardName(sgName string, slot int) string {
	return fmt.Sprintf("%s-%d", sgName, slot)
}

// TestForceFailIfIntentionalNoOpWhenSpdkClientNil verifies the fast path is
// skipped silently when the engine is detached (no SPDK client). Slow path
// proceeds via the existing cleanupShard logic.
func (s *ShardGroupControllerSuite) TestForceFailIfIntentionalNoOpWhenSpdkClientNil(c *C) {
	sg := newTestShardGroup("vol-no-spdk", 2, 1, TestNode1)
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	shard := newTestShard(created, 0, longhorn.ShardStateNormal)

	rctx := &sgReconcileCtx{
		shardGroup: created,
		log:        logrus.NewEntry(logrus.StandardLogger()),
		// spdkClient deliberately nil
	}

	c.Assert(s.controller.forceFailIfIntentional(rctx, shard), IsNil)
	c.Assert(created.Status.IntentionalDeleteSlots, IsNil)
}

// TestForceFailIfIntentionalNoOpWhenSlotFailed verifies the fast path is a
// no-op when the slot is already FAILED - no acceleration is needed and the
// standard slow path (cleanupShard -> InstanceDelete) handles teardown.
func (s *ShardGroupControllerSuite) TestForceFailIfIntentionalNoOpWhenSlotFailed(c *C) {
	sg := newTestShardGroup("vol-slot-failed", 2, 1, TestNode1)
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	shard := newTestShard(created, 0, longhorn.ShardStateFailed)

	fake := &fakeForceFailClient{}
	rctx := &sgReconcileCtx{
		shardGroup: created,
		spdkClient: fake,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	c.Assert(s.controller.forceFailIfIntentional(rctx, shard), IsNil)
	c.Assert(fake.called, Equals, 0)
	c.Assert(created.Status.IntentionalDeleteSlots, IsNil)
}

// TestForceFailIfIntentionalRecordsSlotAndCallsRPC verifies the happy path:
// slot Normal + spdk client present -> annotation set on Shard, slot recorded
// in Status.IntentionalDeleteSlots, and ShardGroupShardForceFail issued.
func (s *ShardGroupControllerSuite) TestForceFailIfIntentionalRecordsSlotAndCallsRPC(c *C) {
	sg := newTestShardGroup("vol-force-fail", 2, 1, TestNode1)
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	shard := newTestShard(created, 1, longhorn.ShardStateNormal)
	createdShard, err := s.lhClient.LonghornV1beta2().Shards(TestNamespace).Create(
		context.TODO(), shard, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(s.lhShardIndexer.Add(createdShard), IsNil)

	fake := &fakeForceFailClient{respCode: codes.OK}
	rctx := &sgReconcileCtx{
		shardGroup: created,
		spdkClient: fake,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	c.Assert(s.controller.forceFailIfIntentional(rctx, createdShard), IsNil)

	// RPC was called with the right arguments.
	c.Assert(fake.called, Equals, 1)
	c.Assert(fake.lastReq.ShardGroupName, Equals, "vol-force-fail")
	c.Assert(fake.lastReq.ShardName, Equals, createdShard.Name)

	// Slot recorded in status (so the replacement bypasses the debounce).
	c.Assert(created.Status.IntentionalDeleteSlots, DeepEquals, []int{1})

	// Annotation persisted on the dying Shard CR.
	persisted, err := s.lhClient.LonghornV1beta2().Shards(TestNamespace).Get(
		context.TODO(), createdShard.Name, metav1.GetOptions{})
	c.Assert(err, IsNil)
	c.Assert(persisted.Annotations[types.ShardAnnotationIntentionalDelete], Equals, "true")
}

// TestForceFailIfIntentionalFallsThroughOnFailedPrecondition verifies that a
// FailedPrecondition from spdk-engine (e.g. the slot is already mid-failure) does
// not surface as an error: the slow path proceeds and the slot is still recorded.
func (s *ShardGroupControllerSuite) TestForceFailIfIntentionalFallsThroughOnFailedPrecondition(c *C) {
	sg := newTestShardGroup("vol-failed-precond", 2, 1, TestNode1)
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	shard := newTestShard(created, 0, longhorn.ShardStateNormal)
	createdShard, err := s.lhClient.LonghornV1beta2().Shards(TestNamespace).Create(
		context.TODO(), shard, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(s.lhShardIndexer.Add(createdShard), IsNil)

	fake := &fakeForceFailClient{respCode: codes.FailedPrecondition}
	rctx := &sgReconcileCtx{
		shardGroup: created,
		spdkClient: fake,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	// FailedPrecondition must not surface as an error to the caller (cleanupShard).
	c.Assert(s.controller.forceFailIfIntentional(rctx, createdShard), IsNil)
	c.Assert(fake.called, Equals, 1)
	// Slot is recorded before the RPC, so the replacement still skips the debounce.
	c.Assert(created.Status.IntentionalDeleteSlots, DeepEquals, []int{0})
}

// TestForceFailIfIntentionalPropagatesUnexpectedRPCError checks that an RPC error other
// than FailedPrecondition propagates to the caller, and that the slot is still recorded
// because recording happens before the RPC.
func (s *ShardGroupControllerSuite) TestForceFailIfIntentionalPropagatesUnexpectedRPCError(c *C) {
	sg := newTestShardGroup("vol-rpc-error", 2, 1, TestNode1)
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	shard := newTestShard(created, 0, longhorn.ShardStateNormal)
	createdShard, err := s.lhClient.LonghornV1beta2().Shards(TestNamespace).Create(
		context.TODO(), shard, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(s.lhShardIndexer.Add(createdShard), IsNil)

	fake := &fakeForceFailClient{respCode: codes.Internal}
	rctx := &sgReconcileCtx{
		shardGroup: created,
		spdkClient: fake,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	// An unexpected RPC error must propagate so the reconcile retries.
	c.Assert(s.controller.forceFailIfIntentional(rctx, createdShard), NotNil)
	c.Assert(fake.called, Equals, 1)
	// Slot is recorded before the RPC is attempted.
	c.Assert(created.Status.IntentionalDeleteSlots, DeepEquals, []int{0})
}

// TestShouldDelayReplaceBypassesForIntentionalSlot verifies that the debounce
// is skipped for slots in IntentionalDeleteSlots even when LastFailureTimestamp
// is fresh and the replenishment-wait setting would otherwise force a delay.
func (s *ShardGroupControllerSuite) TestShouldDelayReplaceBypassesForIntentionalSlot(c *C) {
	sg := newTestShardGroup("vol-bypass", 2, 1, TestNode1)
	sg.Status.IntentionalDeleteSlots = []int{2}

	shard := newTestShard(sg, 2, longhorn.ShardStateFailed)
	// Freshly observed failure - without the bypass, shouldDelayReplace would
	// return true and stall the replace until the replenishment interval elapses.
	shard.Status.LastFailureTimestamp = util.Now()

	rctx := &sgReconcileCtx{
		shardGroup: sg,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}

	c.Assert(s.controller.shouldDelayReplace(rctx, shard), Equals, false)
}

// TestClearCompletedIntentionalDeleteSlotsDropsHealthySlots verifies that
// once a replacement Shard CR reaches Normal+StorageIP, its slot is removed
// from ShardGroup.Status.IntentionalDeleteSlots so the bypass does not
// linger past the recovery cycle.
func (s *ShardGroupControllerSuite) TestClearCompletedIntentionalDeleteSlotsDropsHealthySlots(c *C) {
	sg := newTestShardGroup("vol-clear-completed", 2, 1, TestNode1)
	sg.Status.IntentionalDeleteSlots = []int{0, 1, 2}
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	// slot 0: replacement shard is Normal with StorageIP - should drop.
	healthy := newTestShard(created, 0, longhorn.ShardStateNormal)
	healthy.Status.StorageIP = "10.0.0.10"

	// slot 1: replacement shard exists but is still Failed - should keep.
	stillFailing := newTestShard(created, 1, longhorn.ShardStateFailed)
	stillFailing.Status.StorageIP = "10.0.0.11"

	// slot 2: replacement shard not yet provisioned (missing from map) - should keep.

	rctx := &sgReconcileCtx{
		shardGroup: created,
		shards: map[string]*longhorn.Shard{
			healthy.Name:      healthy,
			stillFailing.Name: stillFailing,
		},
		failedSlots: map[int]struct{}{1: {}},
		log:         logrus.NewEntry(logrus.StandardLogger()),
	}

	c.Assert(s.controller.clearCompletedIntentionalDeleteSlots(rctx), IsNil)

	c.Assert(created.Status.IntentionalDeleteSlots, DeepEquals, []int{1, 2})
}

// TestClearCompletedIntentionalDeleteSlotsKeepsSlotsWithoutSlotStates verifies
// that a slot stays tracked while SPDK slot states are unknown, even when its
// replacement is Normal.
func (s *ShardGroupControllerSuite) TestClearCompletedIntentionalDeleteSlotsKeepsSlotsWithoutSlotStates(c *C) {
	sg := newTestShardGroup("vol-clear-unknown", 2, 1, TestNode1)
	sg.Status.IntentionalDeleteSlots = []int{0}
	replacement := newTestShard(sg, 0, longhorn.ShardStateNormal)
	replacement.Status.StorageIP = "192.0.2.10"

	rctx := &sgReconcileCtx{
		shardGroup: sg,
		shards:     map[string]*longhorn.Shard{replacement.Name: replacement},
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}
	c.Assert(s.controller.clearCompletedIntentionalDeleteSlots(rctx), IsNil)
	c.Assert(sg.Status.IntentionalDeleteSlots, DeepEquals, []int{0})

	rctx.failedSlots = map[int]struct{}{}
	c.Assert(s.controller.clearCompletedIntentionalDeleteSlots(rctx), IsNil)
	c.Assert(len(sg.Status.IntentionalDeleteSlots), Equals, 0)
}

// TestShardStateForRunningInstance verifies that a shard with a Running
// instance becomes Normal unless SPDK reports its slot as failed.
func (s *ShardGroupControllerSuite) TestShardStateForRunningInstance(c *C) {
	testCases := []struct {
		name       string
		current    longhorn.ShardState
		slotFailed bool
		expected   longhorn.ShardState
	}{
		{"new shard", "", false, longhorn.ShardStateNormal},
		{"instance was slow to start", longhorn.ShardStateFailed, false, longhorn.ShardStateNormal},
		{"replacement for a failed slot", longhorn.ShardStateFailed, true, longhorn.ShardStateFailed},
		{"new replacement not yet marked failed", "", true, longhorn.ShardState("")},
		{"replace in flight", longhorn.ShardStateReplacing, false, longhorn.ShardStateReplacing},
		{"already normal", longhorn.ShardStateNormal, false, longhorn.ShardStateNormal},
	}
	for _, tc := range testCases {
		c.Assert(shardStateForRunningInstance(tc.current, tc.slotFailed), Equals, tc.expected, Commentf(tc.name))
	}
}

// TestSyncECHealthRecordsFailedSlots verifies that syncECHealth records the
// slots SPDK reports as failed, and leaves failedSlots nil when it does not get
// slot states.
func (s *ShardGroupControllerSuite) TestSyncECHealthRecordsFailedSlots(c *C) {
	sg := newTestShardGroup("vol-failed-slots", 2, 1, TestNode1)
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	rctx := &sgReconcileCtx{
		shardGroup: created,
		engine:     &longhorn.Engine{},
		spdkClient: &fakeECHealthClient{
			shardGroupResp: &spdkrpc.ShardGroup{
				EcStatus: &spdkrpc.EcStatus{
					Slots: []*spdkrpc.EcSlot{
						{SlotIndex: 0, State: spdkrpc.EcSlotState_EC_SLOT_STATE_NORMAL},
						{SlotIndex: 1, State: spdkrpc.EcSlotState_EC_SLOT_STATE_REPLACING},
						{SlotIndex: 2, State: spdkrpc.EcSlotState_EC_SLOT_STATE_FAILED},
					},
				},
			},
		},
		log: logrus.NewEntry(logrus.StandardLogger()),
	}
	c.Assert(s.controller.syncECHealth(rctx), IsNil)
	c.Assert(rctx.failedSlots, DeepEquals, map[int]struct{}{2: {}})

	noSlotStates := map[string]*fakeECHealthClient{
		"ShardGroupGet fails":               {err: fmt.Errorf("shard group not found")},
		"ShardGroup process is not running": {shardGroupResp: &spdkrpc.ShardGroup{}},
		"EcStatus has no slots":             {shardGroupResp: &spdkrpc.ShardGroup{EcStatus: &spdkrpc.EcStatus{}}},
	}
	for name, client := range noSlotStates {
		rctx := &sgReconcileCtx{
			shardGroup: created,
			engine:     &longhorn.Engine{},
			spdkClient: client,
			log:        logrus.NewEntry(logrus.StandardLogger()),
		}
		c.Assert(s.controller.syncECHealth(rctx), IsNil, Commentf(name))
		c.Assert(rctx.failedSlots, IsNil, Commentf(name))
	}
}

// TestReconcileEvictedShardsWaitsForReplacement verifies that the next shard is
// evicted only when SPDK slot states are available and the previous replacement
// is Normal.
func (s *ShardGroupControllerSuite) TestReconcileEvictedShardsWaitsForReplacement(c *C) {
	testCases := []struct {
		name             string
		replacementState longhorn.ShardState
		failedSlots      map[int]struct{}
		expectedEvicting []int
	}{
		{"replacement slot is failed", longhorn.ShardStateFailed, map[int]struct{}{0: {}}, []int{0}},
		{"slot states are unknown", longhorn.ShardStateNormal, nil, []int{0}},
		{"replacement is rebuilt", longhorn.ShardStateNormal, map[int]struct{}{}, []int{1}},
	}
	for i, tc := range testCases {
		comment := Commentf(tc.name)
		sg := newTestShardGroup(fmt.Sprintf("vol-evict-%d", i), 2, 1, TestNode1)
		sg.Status.EvictingSlots = []int{0}
		sg, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(context.TODO(), sg, metav1.CreateOptions{})
		c.Assert(err, IsNil, comment)
		c.Assert(s.lhShardGroupIndexer.Add(sg), IsNil, comment)

		replacement := newTestShard(sg, 0, tc.replacementState)
		replacement.Status.StorageIP = "192.0.2.10"
		nextToEvict := newTestShard(sg, 1, longhorn.ShardStateNormal)
		nextToEvict.Spec.EvictionRequested = true
		_, err = s.lhClient.LonghornV1beta2().Shards(TestNamespace).Create(context.TODO(), nextToEvict, metav1.CreateOptions{})
		c.Assert(err, IsNil, comment)

		rctx := &sgReconcileCtx{
			shardGroup:  sg,
			shards:      map[string]*longhorn.Shard{replacement.Name: replacement, nextToEvict.Name: nextToEvict},
			failedSlots: tc.failedSlots,
			log:         logrus.NewEntry(logrus.StandardLogger()),
		}
		c.Assert(s.controller.reconcileEvictedShards(rctx), IsNil, comment)
		c.Assert(rctx.shardGroup.Status.EvictingSlots, DeepEquals, tc.expectedEvicting, comment)

		_, err = s.lhClient.LonghornV1beta2().Shards(TestNamespace).Get(context.TODO(), nextToEvict.Name, metav1.GetOptions{})
		evicted := tc.expectedEvicting[0] == nextToEvict.Spec.SlotIndex
		c.Assert(datastore.ErrorIsNotFound(err), Equals, evicted, comment)
	}
}

// fakeECHealthClient is a minimal SPDKServiceClient stub for syncECHealth tests.
// Only ShardGroupGet is implemented; any other method call panics on the nil
// embedded interface, which is the intended fail-loud behavior.
type fakeECHealthClient struct {
	spdkrpc.SPDKServiceClient

	shardGroupResp *spdkrpc.ShardGroup
	err            error
}

func (f *fakeECHealthClient) ShardGroupGet(_ context.Context, _ *spdkrpc.ShardGroupGetRequest, _ ...grpc.CallOption) (*spdkrpc.ShardGroup, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.shardGroupResp, nil
}

// TestDegradedReadEIOEvent verifies the DegradedReadEIO handling: when
// DegradedReadEioDirty is 0, no event fires and the DegradedRead condition is
// False; when it is non-zero, one Warning event fires with the correct reason and
// volume name, and the DegradedRead condition is set True. A second non-zero sync
// does not re-fire the event (the alreadyDegraded latch), and a later sync with the
// counter back to zero flips the condition False.
func (s *ShardGroupControllerSuite) TestDegradedReadEIOEvent(c *C) {
	recorder := s.controller.eventRecorder.(*record.FakeRecorder)

	// Case 1: counter zero - no event expected.
	sg0 := newTestShardGroup("vol-eio-zero", 4, 2, TestNode1)
	created0, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg0, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	rctx0 := &sgReconcileCtx{
		shardGroup: created0,
		engine:     &longhorn.Engine{},
		spdkClient: &fakeECHealthClient{
			shardGroupResp: &spdkrpc.ShardGroup{
				EcStatus: &spdkrpc.EcStatus{DegradedReadEioDirty: 0},
			},
		},
		log: logrus.NewEntry(logrus.StandardLogger()),
	}
	c.Assert(s.controller.syncECHealth(rctx0), IsNil)
	select {
	case event := <-recorder.Events:
		c.Fatalf("expected no event but received: %v", event)
	default:
	}
	cond0 := types.GetCondition(created0.Status.Conditions, longhorn.ShardGroupConditionTypeDegradedRead)
	c.Assert(cond0.Status, Equals, longhorn.ConditionStatusFalse)

	// Case 2: counter non-zero - Warning event with DegradedReadEIO reason.
	sg1 := newTestShardGroup("vol-eio-nonzero", 4, 2, TestNode1)
	created1, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg1, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	rctx1 := &sgReconcileCtx{
		shardGroup: created1,
		engine:     &longhorn.Engine{},
		spdkClient: &fakeECHealthClient{
			shardGroupResp: &spdkrpc.ShardGroup{
				EcStatus: &spdkrpc.EcStatus{DegradedReadEioDirty: 3},
			},
		},
		log: logrus.NewEntry(logrus.StandardLogger()),
	}
	c.Assert(s.controller.syncECHealth(rctx1), IsNil)
	select {
	case event := <-recorder.Events:
		c.Assert(strings.Contains(event, constant.EventReasonDegradedReadEIO), Equals, true)
		c.Assert(strings.Contains(event, created1.Spec.VolumeName), Equals, true)
	default:
		c.Fatal("expected DegradedReadEIO Warning event but none fired")
	}
	cond1 := types.GetCondition(created1.Status.Conditions, longhorn.ShardGroupConditionTypeDegradedRead)
	c.Assert(cond1.Status, Equals, longhorn.ConditionStatusTrue)
	c.Assert(cond1.Reason, Equals, longhorn.ShardGroupConditionReasonDegradedReadEIO)

	// Case 3: counter still non-zero on a later sync - the alreadyDegraded latch dedups,
	// so the condition stays True and no second event fires.
	rctxAgain := &sgReconcileCtx{
		shardGroup: created1,
		engine:     &longhorn.Engine{},
		spdkClient: &fakeECHealthClient{
			shardGroupResp: &spdkrpc.ShardGroup{
				EcStatus: &spdkrpc.EcStatus{DegradedReadEioDirty: 5},
			},
		},
		log: logrus.NewEntry(logrus.StandardLogger()),
	}
	c.Assert(s.controller.syncECHealth(rctxAgain), IsNil)
	select {
	case event := <-recorder.Events:
		c.Fatalf("expected no second event but received: %v", event)
	default:
	}
	cond2 := types.GetCondition(created1.Status.Conditions, longhorn.ShardGroupConditionTypeDegradedRead)
	c.Assert(cond2.Status, Equals, longhorn.ConditionStatusTrue)

	// Case 4: counter returns to zero (ShardGroup process recreated) - the condition
	// flips back to False.
	rctxCleared := &sgReconcileCtx{
		shardGroup: created1,
		engine:     &longhorn.Engine{},
		spdkClient: &fakeECHealthClient{
			shardGroupResp: &spdkrpc.ShardGroup{
				EcStatus: &spdkrpc.EcStatus{DegradedReadEioDirty: 0},
			},
		},
		log: logrus.NewEntry(logrus.StandardLogger()),
	}
	c.Assert(s.controller.syncECHealth(rctxCleared), IsNil)
	cond3 := types.GetCondition(created1.Status.Conditions, longhorn.ShardGroupConditionTypeDegradedRead)
	c.Assert(cond3.Status, Equals, longhorn.ConditionStatusFalse)
}

// fakeGrowClient is a minimal SPDKServiceClient stub for syncShardGrow tests.
// It records which expansion RPCs were issued, and in what order, so tests can
// pin the ordering invariant: ShardGroupExpandPrecheck must complete
// successfully before any resize RPC (per-shard ShardExpand included) is
// attempted.
type fakeGrowClient struct {
	spdkrpc.SPDKServiceClient

	sgPrecheckErr error // returned by ShardGroupExpandPrecheck; nil means accepted

	enginePrecheckCalled int
	sgPrecheckCalled     int
	shardExpandCalled    int
	sgExpandCalled       int
	engineExpandCalled   int

	calls []string // ordered RPC log
}

func (f *fakeGrowClient) EngineExpandPrecheck(_ context.Context, _ *spdkrpc.EngineExpandPrecheckRequest, _ ...grpc.CallOption) (*spdkrpc.EngineExpandPrecheckResponse, error) {
	f.enginePrecheckCalled++
	f.calls = append(f.calls, "enginePrecheck")
	return &spdkrpc.EngineExpandPrecheckResponse{ExpansionRequired: true}, nil
}

func (f *fakeGrowClient) ShardGroupExpandPrecheck(_ context.Context, _ *spdkrpc.ShardGroupExpandPrecheckRequest, _ ...grpc.CallOption) (*spdkrpc.ShardGroupExpandPrecheckResponse, error) {
	f.sgPrecheckCalled++
	f.calls = append(f.calls, "sgPrecheck")
	if f.sgPrecheckErr != nil {
		return nil, f.sgPrecheckErr
	}
	return &spdkrpc.ShardGroupExpandPrecheckResponse{}, nil
}

func (f *fakeGrowClient) ShardExpand(_ context.Context, _ *spdkrpc.ShardExpandRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.shardExpandCalled++
	f.calls = append(f.calls, "shardExpand")
	return &emptypb.Empty{}, nil
}

func (f *fakeGrowClient) ShardGroupExpand(_ context.Context, _ *spdkrpc.ShardGroupExpandRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.sgExpandCalled++
	f.calls = append(f.calls, "sgExpand")
	return &emptypb.Empty{}, nil
}

func (f *fakeGrowClient) EngineExpand(_ context.Context, _ *spdkrpc.EngineExpandRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	f.engineExpandCalled++
	f.calls = append(f.calls, "engineExpand")
	return &emptypb.Empty{}, nil
}

// callIndex returns the position of the first occurrence of name in the
// ordered RPC log, or -1 when it was never issued.
func (f *fakeGrowClient) callIndex(name string) int {
	for i, call := range f.calls {
		if call == name {
			return i
		}
	}
	return -1
}

// newGrowTestFixture builds a ShardGroup, matching Volume (registered in the
// volume indexer so GetVolumeRO resolves), and one scheduled Shard (in the
// client, indexer, and rctx.shards) so syncShardGrow's per-shard resize loop
// is exercised. It routes per-shard-node SPDK dials to the given fake client.
func (s *ShardGroupControllerSuite) newGrowTestFixture(c *C, name string, volumeSize, creationSize int64, fake *fakeGrowClient) *sgReconcileCtx {
	sg := newTestShardGroup(name, 4, 2, TestNode1)
	sg.Spec.CreationSize = creationSize
	created, err := s.lhClient.LonghornV1beta2().ShardGroups(TestNamespace).Create(
		context.TODO(), sg, metav1.CreateOptions{})
	c.Assert(err, IsNil)

	volume := &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: TestNamespace,
		},
		Spec: longhorn.VolumeSpec{
			Size: volumeSize,
		},
	}
	createdVolume, err := s.lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(
		context.TODO(), volume, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(s.lhVolumeIndexer.Add(createdVolume), IsNil)

	shard := &longhorn.Shard{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-0", name),
			Namespace: TestNamespace,
		},
		Spec: longhorn.ShardSpec{
			ShardGroupName: name,
			SlotIndex:      0,
			NodeID:         TestNode1,
		},
	}
	createdShard, err := s.lhClient.LonghornV1beta2().Shards(TestNamespace).Create(
		context.TODO(), shard, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(s.lhShardIndexer.Add(createdShard), IsNil)

	s.controller.dialSPDKFn = func(string) (spdkrpc.SPDKServiceClient, *grpc.ClientConn, error) {
		// The dummy conn is never connected (grpc.NewClient is lazy); it only
		// gives the shard loop something valid to Close.
		conn, dialErr := grpc.NewClient("passthrough:///stub", grpc.WithTransportCredentials(insecure.NewCredentials()))
		c.Assert(dialErr, IsNil)
		return fake, conn, nil
	}

	return &sgReconcileCtx{
		shardGroup: created,
		shards:     map[string]*longhorn.Shard{createdShard.Name: createdShard},
		engine:     &longhorn.Engine{},
		spdkClient: fake,
		log:        logrus.NewEntry(logrus.StandardLogger()),
	}
}

// TestSyncShardGrowPrecheckRejectionSkipsResize verifies the terminal path:
// a FailedPrecondition from ShardGroupExpandPrecheck (growth ceiling) returns
// nil without setting GrowInProgress or issuing any resize RPC, and records a
// Warning event. This pins the safety invariant that a rejected expansion
// leaves every shard untouched - a future reorder of the precheck after the
// resize loop would trip the GrowInProgress and RPC-count assertions.
func (s *ShardGroupControllerSuite) TestSyncShardGrowPrecheckRejectionSkipsResize(c *C) {
	recorder := s.controller.eventRecorder.(*record.FakeRecorder)
	fake := &fakeGrowClient{sgPrecheckErr: status.Error(codes.FailedPrecondition, "exceeds growth ceiling")}
	rctx := s.newGrowTestFixture(c, "vol-grow-rejected", 110, 10, fake)

	c.Assert(s.controller.syncShardGrow(rctx), IsNil)

	c.Assert(fake.sgPrecheckCalled, Equals, 1)
	c.Assert(fake.shardExpandCalled, Equals, 0)
	c.Assert(fake.sgExpandCalled, Equals, 0)
	c.Assert(fake.engineExpandCalled, Equals, 0)
	c.Assert(rctx.shardGroup.Status.GrowInProgress, Equals, false)

	select {
	case event := <-recorder.Events:
		c.Assert(strings.Contains(event, constant.EventReasonFailedExpansion), Equals, true)
	default:
		c.Fatal("expected FailedExpansion Warning event but none fired")
	}
}

// TestSyncShardGrowPrecheckTransientErrorRetries verifies the retry path: a
// non-FailedPrecondition error (outage, timeout, rebuild in progress) surfaces
// to the caller for a rate-limited requeue instead of being swallowed, and no
// resize RPC is attempted.
func (s *ShardGroupControllerSuite) TestSyncShardGrowPrecheckTransientErrorRetries(c *C) {
	fake := &fakeGrowClient{sgPrecheckErr: status.Error(codes.Unavailable, "connection refused")}
	rctx := s.newGrowTestFixture(c, "vol-grow-transient", 20, 10, fake)

	c.Assert(s.controller.syncShardGrow(rctx), NotNil)

	c.Assert(fake.sgPrecheckCalled, Equals, 1)
	c.Assert(fake.shardExpandCalled, Equals, 0)
	c.Assert(fake.sgExpandCalled, Equals, 0)
	c.Assert(fake.engineExpandCalled, Equals, 0)
	c.Assert(rctx.shardGroup.Status.GrowInProgress, Equals, false)
}

// TestSyncShardGrowPrecheckAcceptedProceeds verifies the happy path: an
// accepted precheck lets the expansion proceed - GrowInProgress is set and the
// resize RPCs are issued in order: precheck, per-shard ShardExpand,
// ShardGroupExpand, EngineExpand.
func (s *ShardGroupControllerSuite) TestSyncShardGrowPrecheckAcceptedProceeds(c *C) {
	fake := &fakeGrowClient{}
	rctx := s.newGrowTestFixture(c, "vol-grow-accepted", 20, 10, fake)

	c.Assert(s.controller.syncShardGrow(rctx), IsNil)

	c.Assert(fake.enginePrecheckCalled, Equals, 1)
	c.Assert(fake.sgPrecheckCalled, Equals, 1)
	c.Assert(fake.shardExpandCalled, Equals, 1)
	c.Assert(fake.sgExpandCalled, Equals, 1)
	c.Assert(fake.engineExpandCalled, Equals, 1)
	c.Assert(rctx.shardGroup.Status.GrowInProgress, Equals, true)

	// Pin the ordering invariant end to end.
	sgPrecheckIdx := fake.callIndex("sgPrecheck")
	shardExpandIdx := fake.callIndex("shardExpand")
	sgExpandIdx := fake.callIndex("sgExpand")
	engineExpandIdx := fake.callIndex("engineExpand")
	c.Assert(sgPrecheckIdx < shardExpandIdx, Equals, true)
	c.Assert(shardExpandIdx < sgExpandIdx, Equals, true)
	c.Assert(sgExpandIdx < engineExpandIdx, Equals, true)
}

// TestConcurrentShardRebuildLimit verifies the per-node rebuild limit is enforced
// strictly: an in-memory reservation blocks a sibling ShardGroup even before the first
// group's RebuildInProgress flag has propagated, and the slot frees once the rebuild
// finishes.
func (s *ShardGroupControllerSuite) TestConcurrentShardRebuildLimit(c *C) {
	settingIndexer := s.informerFactories.LhInformerFactory.Longhorn().V1beta2().Settings().Informer().GetIndexer()
	c.Assert(settingIndexer.Add(newSetting(string(types.SettingNameConcurrentReplicaRebuildPerNodeLimit), "1")), IsNil)

	sgA := newTestShardGroup("vol-rebuild-a", 4, 2, TestNode1)
	sgB := newTestShardGroup("vol-rebuild-b", 4, 2, TestNode1)
	c.Assert(s.lhShardGroupIndexer.Add(sgA), IsNil)
	c.Assert(s.lhShardGroupIndexer.Add(sgB), IsNil)

	// A takes the only slot via an in-memory reservation. Its RebuildInProgress is still
	// false, so a bare cache count would not see it - the reservation is what holds the slot.
	can, err := s.controller.canStartShardRebuild(sgA)
	c.Assert(err, IsNil)
	c.Assert(can, Equals, true)

	// B is blocked strictly by A's reservation, before any durable flag is set.
	can, err = s.controller.canStartShardRebuild(sgB)
	c.Assert(err, IsNil)
	c.Assert(can, Equals, false)

	// A asking again is idempotent - it already holds the slot, does not consume a second.
	can, err = s.controller.canStartShardRebuild(sgA)
	c.Assert(err, IsNil)
	c.Assert(can, Equals, true)

	// A's rebuild is now actually running: the durable flag carries the count and B stays blocked.
	sgA.Status.RebuildInProgress = true
	c.Assert(s.lhShardGroupIndexer.Update(sgA), IsNil)
	can, err = s.controller.canStartShardRebuild(sgB)
	c.Assert(err, IsNil)
	c.Assert(can, Equals, false)

	// A finishes: the freed slot lets B proceed.
	sgA.Status.RebuildInProgress = false
	c.Assert(s.lhShardGroupIndexer.Update(sgA), IsNil)
	can, err = s.controller.canStartShardRebuild(sgB)
	c.Assert(err, IsNil)
	c.Assert(can, Equals, true)
}

// shardAddressTestCases maps a storage IP to the host part expected in the
// addresses built from it. SPDK parses these addresses with net.SplitHostPort,
// so IPv6 hosts must be bracketed.
var shardAddressTestCases = map[string]string{
	"10.0.0.10": "10.0.0.10",
	"fd00::5":   "[fd00::5]",
}

func (s *ShardGroupControllerSuite) TestSyncStatusBuildsShardAddressMap(c *C) {
	for storageIP, expectedHost := range shardAddressTestCases {
		sg := newTestShardGroup("vol-address-map", 2, 1, TestNode1)
		shard := newTestShard(sg, 1, longhorn.ShardStateNormal)
		shard.Status.StorageIP = storageIP
		shard.Status.Port = 20001

		rctx := &sgReconcileCtx{
			shardGroup: sg,
			shards:     map[string]*longhorn.Shard{shard.Name: shard},
			log:        logrus.NewEntry(logrus.StandardLogger()),
		}

		c.Assert(s.controller.syncStatus(rctx), IsNil)
		c.Assert(sg.Status.ECShardAddressMap, DeepEquals, map[string]string{"1": expectedHost + ":20001"})
	}
}

func (s *ShardGroupControllerSuite) TestDialSPDKTarget(c *C) {
	imIndexer := s.informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer()
	podIndexer := s.informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	for storageIP, expectedHost := range shardAddressTestCases {
		im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, storageIP,
			nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		pod := newPod(&corev1.PodStatus{PodIP: storageIP, Phase: corev1.PodRunning}, im.Name, im.Namespace, TestNode1)
		c.Assert(imIndexer.Add(im), IsNil)
		c.Assert(podIndexer.Add(pod), IsNil)

		_, conn, err := s.controller.dialSPDK(TestNode1)
		c.Assert(err, IsNil)
		target := conn.Target()
		c.Assert(conn.Close(), IsNil)
		c.Assert(target, Equals, fmt.Sprintf("%s:%d", expectedHost, engineapi.InstanceManagerSpdkServiceDefaultPort))
	}
}

// fakeShardInstanceServer reports every instance as running on port.
type fakeShardInstanceServer struct {
	fakeInstanceServiceLogServer

	port int32
}

func (f *fakeShardInstanceServer) InstanceGet(_ context.Context, req *imrpc.InstanceGetRequest) (*imrpc.InstanceResponse, error) {
	return &imrpc.InstanceResponse{
		Spec:   &imrpc.InstanceSpec{Name: req.Name, Type: req.Type, DataEngine: req.DataEngine},
		Status: &imrpc.InstanceStatus{State: string(longhorn.InstanceStateRunning), PortStart: f.port},
	}, nil
}

type fakeShardReplaceClient struct {
	spdkrpc.SPDKServiceClient

	lastReq *spdkrpc.ShardGroupShardReplaceRequest
}

func (f *fakeShardReplaceClient) ShardGroupShardReplace(_ context.Context, in *spdkrpc.ShardGroupShardReplaceRequest, _ ...grpc.CallOption) (*spdkrpc.ShardGroupShardReplaceResponse, error) {
	f.lastReq = in
	return &spdkrpc.ShardGroupShardReplaceResponse{}, nil
}

func (s *ShardGroupControllerSuite) TestTriggerShardReplaceAddress(c *C) {
	// The instance manager client dials the fixed instance service port, so serve a fake one on loopback.
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", engineapi.InstanceManagerInstanceServiceDefaultPort))
	if err != nil {
		c.Skip(fmt.Sprintf("instance service port is unavailable: %v", err))
	}
	server := grpc.NewServer()
	instanceServer := &fakeShardInstanceServer{port: 20001}
	imrpc.RegisterInstanceServiceServer(server, instanceServer)
	healthpb.RegisterHealthServer(server, instanceServer)
	go func() {
		_ = server.Serve(listener)
	}()
	defer server.Stop()

	im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, "127.0.0.1",
		nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	im.Status.APIMinVersion = engineapi.MinInstanceManagerAPIVersion
	im.Status.APIVersion = engineapi.CurrentInstanceManagerAPIVersion
	c.Assert(s.informerFactories.LhInformerFactory.Longhorn().V1beta2().InstanceManagers().Informer().GetIndexer().Add(im), IsNil)

	sg := newTestShardGroup("vol-replace-address", 2, 1, TestNode1)
	slot := 0
	for storageIP, expectedHost := range shardAddressTestCases {
		shard := newTestShard(sg, slot, longhorn.ShardStateFailed)
		slot++
		shard.Spec.NodeID = TestNode1
		shard.Status.StorageIP = storageIP
		shard, err = s.lhClient.LonghornV1beta2().Shards(TestNamespace).Create(context.TODO(), shard, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(s.lhShardIndexer.Add(shard), IsNil)

		spdkClient := &fakeShardReplaceClient{}
		rctx := &sgReconcileCtx{
			shardGroup: sg,
			spdkClient: spdkClient,
			log:        logrus.NewEntry(logrus.StandardLogger()),
		}

		c.Assert(s.controller.triggerShardReplace(rctx, shard), IsNil)
		c.Assert(spdkClient.lastReq, NotNil)
		c.Assert(spdkClient.lastReq.ShardAddress, Equals, expectedHost+":20001")
	}
}

// TestSyncShardInstanceState verifies that syncShardInstance marks a shard
// with a Running instance Normal only when the shard has a storage IP and SPDK
// does not report its slot as failed.
func (s *ShardGroupControllerSuite) TestSyncShardInstanceState(c *C) {
	// The instance manager client dials the fixed instance service port, so serve a fake one on loopback.
	listener, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", engineapi.InstanceManagerInstanceServiceDefaultPort))
	if err != nil {
		c.Skip(fmt.Sprintf("instance service port is unavailable: %v", err))
	}
	server := grpc.NewServer()
	instanceServer := &fakeShardInstanceServer{port: 20001}
	imrpc.RegisterInstanceServiceServer(server, instanceServer)
	healthpb.RegisterHealthServer(server, instanceServer)
	go func() {
		_ = server.Serve(listener)
	}()
	defer server.Stop()

	im := newInstanceManager(TestInstanceManagerName, longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, "127.0.0.1",
		nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
	im.Status.IPFamily = types.DataPlaneIPFamilyIPv6
	node := newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, "")
	lhInformers := s.informerFactories.LhInformerFactory.Longhorn().V1beta2()
	c.Assert(lhInformers.InstanceManagers().Informer().GetIndexer().Add(im), IsNil)
	c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(node), IsNil)
	podIndexer := s.informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	ipv4Only := []corev1.PodIP{{IP: "192.0.2.10"}}
	dualStack := []corev1.PodIP{{IP: "192.0.2.10"}, {IP: "2001:db8::10"}}
	testCases := []struct {
		name              string
		podIPs            []corev1.PodIP
		failedSlots       map[int]struct{}
		expectedState     longhorn.ShardState
		expectedStorageIP string
	}{
		{"storage IP and healthy slot", dualStack, map[int]struct{}{}, longhorn.ShardStateNormal, "2001:db8::10"},
		{"storage IP and failed slot", dualStack, map[int]struct{}{1: {}}, longhorn.ShardStateFailed, "2001:db8::10"},
		{"no storage IP and healthy slot", ipv4Only, map[int]struct{}{}, longhorn.ShardStateFailed, ""},
	}
	for i, tc := range testCases {
		comment := Commentf(tc.name)
		pod := newPod(&corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "192.0.2.10", PodIPs: tc.podIPs}, im.Name, im.Namespace, TestNode1)
		c.Assert(podIndexer.Add(pod), IsNil, comment)

		sg := newTestShardGroup(fmt.Sprintf("vol-instance-state-%d", i), 2, 1, TestNode1)
		shard := newTestShard(sg, 1, longhorn.ShardStateFailed)
		shard.Spec.NodeID = TestNode1
		shard.Spec.DiskUUID = TestDiskID1
		shard.Status.StorageIP = "2001:db8::99"
		shard, err = s.lhClient.LonghornV1beta2().Shards(TestNamespace).Create(context.TODO(), shard, metav1.CreateOptions{})
		c.Assert(err, IsNil, comment)
		c.Assert(s.lhShardIndexer.Add(shard), IsNil, comment)

		rctx := &sgReconcileCtx{
			shardGroup:  sg,
			failedSlots: tc.failedSlots,
			log:         logrus.NewEntry(logrus.StandardLogger()),
		}
		c.Assert(s.controller.syncShardInstance(rctx, shard.DeepCopy()), IsNil, comment)

		updated, err := s.lhClient.LonghornV1beta2().Shards(TestNamespace).Get(context.TODO(), shard.Name, metav1.GetOptions{})
		c.Assert(err, IsNil, comment)
		c.Assert(updated.Status.State, Equals, tc.expectedState, comment)
		c.Assert(updated.Status.StorageIP, Equals, tc.expectedStorageIP, comment)
		c.Assert(updated.Status.Port, Equals, int32(20001), comment)
	}
}

// TestRefreshShardGroupProcessStatus verifies that the ShardGroup records the
// identity of its process also when the instance manager pod cannot give a
// storage IP of its IP family. syncProcess reads HeadLvolUUID to decide
// salvage, and the teardown needs InstanceManagerName.
func (s *ShardGroupControllerSuite) TestRefreshShardGroupProcessStatus(c *C) {
	testCases := map[string]struct {
		podIPs          []corev1.PodIP
		expectStorageIP string
	}{
		"pod with an IPv6 address gives the storage IP": {
			podIPs:          []corev1.PodIP{{IP: "192.0.2.10"}, {IP: "2001:db8::10"}},
			expectStorageIP: "2001:db8::10",
		},
		"pod without an IPv6 address keeps the process identity": {
			podIPs:          []corev1.PodIP{{IP: "192.0.2.10"}},
			expectStorageIP: "",
		},
	}
	podIndexer := s.informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
	for name, tc := range testCases {
		im := newInstanceManager("im-sg", longhorn.InstanceManagerStateRunning, TestNode1, TestNode1, "192.0.2.10",
			nil, nil, nil, longhorn.DataEngineTypeV2, TestInstanceManagerImage, false)
		pod := newPod(&corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "192.0.2.10", PodIPs: tc.podIPs}, im.Name, TestNamespace, TestNode1)
		im.Status.IPFamily = types.DataPlaneIPFamilyIPv6
		c.Assert(podIndexer.Add(pod), IsNil)

		sg := newTestShardGroup("vol-refresh", 2, 1, TestNode1)
		sg.Status.StorageIP = "2001:db8::99"
		rctx := &sgReconcileCtx{shardGroup: sg, log: logrus.NewEntry(logrus.StandardLogger())}
		instance := &longhorn.InstanceProcess{Status: longhorn.InstanceProcessStatus{
			State: longhorn.InstanceStateRunning, PortStart: 20100, Endpoint: "nqn.test", UUID: "head-lvol-uuid",
		}}

		c.Assert(s.controller.refreshShardGroupProcessStatus(rctx, im, instance), IsNil, Commentf(name))
		c.Assert(sg.Status.StorageIP, Equals, tc.expectStorageIP, Commentf(name))
		c.Assert(sg.Status.InstanceManagerName, Equals, im.Name, Commentf(name))
		c.Assert(sg.Status.HeadLvolUUID, Equals, "head-lvol-uuid", Commentf(name))
		c.Assert(sg.Status.ProcessState, Equals, longhorn.InstanceStateRunning, Commentf(name))
		c.Assert(sg.Status.Port, Equals, int32(20100), Commentf(name))
		c.Assert(podIndexer.Delete(pod), IsNil)
	}
}
