package controller

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etypes "github.com/longhorn/longhorn-engine/pkg/types"
	imclient "github.com/longhorn/longhorn-instance-manager/pkg/client"
	imrpc "github.com/longhorn/types/pkg/generated/imrpc"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/scheduler"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

// mockEngineClientProxy wraps EngineSimulator and overrides ReplicaRebuildVerify for test control.
type mockEngineClientProxy struct {
	*engineapi.EngineSimulator
	verifyErr    error
	verifyCalled []string // replica names passed to ReplicaRebuildVerify
	removeCalled []string // replica names passed to ReplicaRemove
}

func TestGetBinaryClientForEngineSkipsNonV1Engines(t *testing.T) {
	for _, dataEngine := range []longhorn.DataEngineType{
		longhorn.DataEngineTypeV2,
		longhorn.DataEngineTypeLocal,
	} {
		t.Run(string(dataEngine), func(t *testing.T) {
			client, err := GetBinaryClientForEngine(&longhorn.Engine{
				Spec: longhorn.EngineSpec{
					InstanceSpec: longhorn.InstanceSpec{DataEngine: dataEngine},
				},
			}, nil, "")
			require.NoError(t, err)
			require.Nil(t, client)
		})
	}
}

var _ engineapi.EngineClientProxy = (*mockEngineClientProxy)(nil)

func (m *mockEngineClientProxy) Close() {}

func (m *mockEngineClientProxy) ReplicaRebuildVerify(_ *longhorn.Engine, replicaName, _ string) error {
	m.verifyCalled = append(m.verifyCalled, replicaName)
	return m.verifyErr
}

func (m *mockEngineClientProxy) ReplicaRemove(_ *longhorn.Engine, _, replicaName string) error {
	m.removeCalled = append(m.removeCalled, replicaName)
	return nil
}

func TestNeedStatusUpdate(t *testing.T) {
	newMonitor := func() *EngineMonitor {
		logger := logrus.New()
		logger.Out = io.Discard
		return &EngineMonitor{
			logger: logger,
		}
	}

	newEngine := func(nominalSize, volumeHeadSize int64) *longhorn.Engine {
		return &longhorn.Engine{
			Spec: longhorn.EngineSpec{
				InstanceSpec: longhorn.InstanceSpec{
					VolumeSize: nominalSize,
				},
			},
			Status: longhorn.EngineStatus{
				Snapshots: map[string]*longhorn.SnapshotInfo{
					etypes.VolumeHeadName: {
						Size: strconv.FormatInt(volumeHeadSize, 10),
					},
				},
			},
		}
	}

	type testCase struct {
		existingEngine         *longhorn.Engine
		engine                 *longhorn.Engine
		monitor                *EngineMonitor
		expectNeedStatusUpdate bool
		expectRateLimited      bool
	}
	tests := map[string]testCase{}

	tc := testCase{
		existingEngine:         newEngine(TestVolumeSize, TestVolumeSize/2),
		engine:                 newEngine(TestVolumeSize, TestVolumeSize/2),
		monitor:                newMonitor(),
		expectNeedStatusUpdate: false,
		expectRateLimited:      false,
	}
	tests["no field changed"] = tc

	tc = testCase{
		existingEngine:         newEngine(TestVolumeSize, TestVolumeSize/2),
		engine:                 newEngine(TestVolumeSize, TestVolumeSize/2),
		monitor:                newMonitor(),
		expectNeedStatusUpdate: true,
		expectRateLimited:      false,
	}
	tc.existingEngine.Status.CurrentImage = TestEngineImageName
	tc.engine.Status.CurrentImage = "different"
	tests["arbitrary field changed"] = tc

	tc = testCase{
		existingEngine:         newEngine(TestVolumeSize, TestVolumeSize/2),
		engine:                 newEngine(TestVolumeSize, TestVolumeSize/2),
		monitor:                newMonitor(),
		expectNeedStatusUpdate: true,
		expectRateLimited:      false,
	}
	tc.engine.Status.EngineRestoreError = "restore engine: submit read blob: Input/output error"
	tests["engine restore error changed"] = tc

	tc = testCase{
		existingEngine:         newEngine(1*util.GiB, 512*util.MiB),
		engine:                 newEngine(1*util.GiB, 512*util.MiB+1*util.MiB+1),
		monitor:                newMonitor(),
		expectNeedStatusUpdate: true,
		expectRateLimited:      false,
	}
	tests["size update larger than threshold, 1 GiB volume"] = tc

	tc = testCase{
		existingEngine:         newEngine(50*util.GiB, 25*util.GiB),
		engine:                 newEngine(50*util.GiB, 25*util.GiB+50*util.MiB+1),
		monitor:                newMonitor(),
		expectNeedStatusUpdate: true,
		expectRateLimited:      false,
	}
	tests["size update larger than threshold, 50 GiB volume"] = tc

	tc = testCase{
		existingEngine:         newEngine(150*util.GiB, 75*util.GiB),
		engine:                 newEngine(150*util.GiB, 75*util.GiB+100*util.MiB+1),
		monitor:                newMonitor(),
		expectNeedStatusUpdate: true,
		expectRateLimited:      false,
	}
	tests["size update larger than threshold, 150 GiB volume"] = tc

	tc = testCase{
		existingEngine:         newEngine(1*util.GiB, 512*util.MiB),
		engine:                 newEngine(1*util.GiB, 512*util.MiB+1*util.MiB-1),
		monitor:                newMonitor(),
		expectNeedStatusUpdate: true,
		expectRateLimited:      true,
	}
	tests["size update smaller than threshold, 1 GiB volume"] = tc

	tc = testCase{
		existingEngine:         newEngine(50*util.GiB, 25*util.GiB),
		engine:                 newEngine(50*util.GiB, 25*util.GiB+50*util.MiB-1),
		monitor:                newMonitor(),
		expectNeedStatusUpdate: true,
		expectRateLimited:      true,
	}
	tests["size update smaller than threshold, 50 GiB volume"] = tc

	tc = testCase{
		existingEngine:         newEngine(150*util.GiB, 75*util.GiB),
		engine:                 newEngine(150*util.GiB, 75*util.GiB+100*util.MiB-1),
		monitor:                newMonitor(),
		expectNeedStatusUpdate: true,
		expectRateLimited:      true,
	}
	tests["size update smaller than threshold, 150 GiB volume"] = tc

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert := require.New(t)
			needStatusUpdate, rateLimited := tc.monitor.needStatusUpdate(tc.existingEngine, tc.engine)
			assert.Equal(tc.expectNeedStatusUpdate, needStatusUpdate, "needStatusUpdate")
			assert.Equal(tc.expectRateLimited, rateLimited, "rateLimited")
		})
	}
}

func TestIsBackupRestoreFailed(t *testing.T) {
	tests := map[string]struct {
		status   longhorn.EngineStatus
		expected bool
	}{
		"no restore status": {
			status:   longhorn.EngineStatus{},
			expected: false,
		},
		"replica restoring without error": {
			status: longhorn.EngineStatus{
				RestoreStatus: map[string]*longhorn.RestoreStatus{
					"tcp://10.0.0.1:10000": {IsRestoring: true},
				},
			},
			expected: false,
		},
		"replica error while not restoring": {
			status: longhorn.EngineStatus{
				RestoreStatus: map[string]*longhorn.RestoreStatus{
					"tcp://10.0.0.1:10000": {Error: "replica restore failed"},
				},
			},
			expected: true,
		},
		"restoring replica with error is not yet failed": {
			// A replica that is still restoring is not counted as failed even if it
			// also reports an error.
			status: longhorn.EngineStatus{
				RestoreStatus: map[string]*longhorn.RestoreStatus{
					"tcp://10.0.0.1:10000": {IsRestoring: true, Error: "replica restore failed"},
				},
			},
			expected: false,
		},
		"errored replica while another is still restoring": {
			// Regardless of map iteration order, a still-restoring replica means the
			// attempt is not failed yet.
			status: longhorn.EngineStatus{
				RestoreStatus: map[string]*longhorn.RestoreStatus{
					"tcp://10.0.0.1:10000": {Error: "replica restore failed"},
					"tcp://10.0.0.2:10000": {IsRestoring: true},
					"tcp://10.0.0.3:10000": {},
				},
			},
			expected: false,
		},
		"errored replica after all replicas stopped restoring": {
			status: longhorn.EngineStatus{
				RestoreStatus: map[string]*longhorn.RestoreStatus{
					"tcp://10.0.0.1:10000": {},
					"tcp://10.0.0.2:10000": {Error: "replica restore failed"},
				},
			},
			expected: true,
		},
		"engine-level error only": {
			status: longhorn.EngineStatus{
				EngineRestoreError: "restore engine: submit read blob: Input/output error",
			},
			expected: true,
		},
		"engine-level error with stale restoring replica": {
			// An error left over from a previous attempt must not mark the
			// restore as failed while a replica is still restoring the new
			// attempt.
			status: longhorn.EngineStatus{
				EngineRestoreError: "restore engine: submit read blob: Input/output error",
				RestoreStatus: map[string]*longhorn.RestoreStatus{
					"tcp://10.0.0.1:10000": {IsRestoring: true},
				},
			},
			expected: false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			require.New(t).Equal(tc.expected, isBackupRestoreFailed(&tc.status))
		})
	}
}

func TestShouldAbandonRestore(t *testing.T) {
	now := time.Now()
	exhausted := now.Add(-restoreErrorRetryBudget)
	withinBudget := now.Add(-restoreErrorRetryBudget / 2)

	tests := map[string]struct {
		isDRVolume      bool
		firstErrorAt    time.Time
		expectedAbandon bool
		expectedStart   time.Time
	}{
		"first engine-error sighting starts the timer without abandoning": {
			expectedAbandon: false,
			expectedStart:   now,
		},
		"engine error within the budget keeps retrying": {
			firstErrorAt:    withinBudget,
			expectedAbandon: false,
			expectedStart:   withinBudget,
		},
		"engine error past the budget abandons before a new attempt": {
			firstErrorAt:    exhausted,
			expectedAbandon: true,
			expectedStart:   exhausted,
		},
		"DR volume never abandons": {
			isDRVolume:      true,
			firstErrorAt:    exhausted,
			expectedAbandon: false,
			expectedStart:   exhausted,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			abandon, firstErrorAt := shouldAbandonRestore(tc.isDRVolume, tc.firstErrorAt, now)
			require.New(t).Equal(tc.expectedAbandon, abandon)
			require.New(t).Equal(tc.expectedStart, firstErrorAt)
		})
	}
}

func TestFillRestoreStatusErrors(t *testing.T) {
	const errMsg = "failed to restore backup: NoSuchKey"

	tests := map[string]struct {
		rsMap             map[string]*longhorn.RestoreStatus
		replicaAddressMap map[string]string
		expected          map[string]*longhorn.RestoreStatus
	}{
		"empty rsMap creates entries from replica addresses": {
			rsMap: map[string]*longhorn.RestoreStatus{},
			replicaAddressMap: map[string]string{
				"replica-1": "10.0.0.1:10000",
				"replica-2": "10.0.0.2:10000",
			},
			expected: map[string]*longhorn.RestoreStatus{
				"tcp://10.0.0.1:10000": {Error: errMsg},
				"tcp://10.0.0.2:10000": {Error: errMsg},
			},
		},
		"nil rsMap creates entries from replica addresses": {
			rsMap: nil,
			replicaAddressMap: map[string]string{
				"replica-1": "10.0.0.1:10000",
			},
			expected: map[string]*longhorn.RestoreStatus{
				"tcp://10.0.0.1:10000": {Error: errMsg},
			},
		},
		"existing errors are preserved, gaps are filled, restoring is cleared": {
			rsMap: map[string]*longhorn.RestoreStatus{
				"tcp://10.0.0.1:10000": {Error: "replica-specific failure"},
				"tcp://10.0.0.2:10000": {IsRestoring: true},
			},
			expected: map[string]*longhorn.RestoreStatus{
				"tcp://10.0.0.1:10000": {Error: "replica-specific failure"},
				"tcp://10.0.0.2:10000": {Error: errMsg},
			},
		},
		"partial rsMap gains entries for unreported replicas": {
			rsMap: map[string]*longhorn.RestoreStatus{
				"tcp://10.0.0.1:10000": {Error: "replica-specific failure"},
			},
			replicaAddressMap: map[string]string{
				"replica-1": "10.0.0.1:10000",
				"replica-2": "10.0.0.2:10000",
			},
			expected: map[string]*longhorn.RestoreStatus{
				"tcp://10.0.0.1:10000": {Error: "replica-specific failure"},
				"tcp://10.0.0.2:10000": {Error: errMsg},
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			require.New(t).Equal(tc.expected, fillRestoreStatusErrors(tc.rsMap, tc.replicaAddressMap, errMsg))
		})
	}
}

func TestAreV2ReplicasReadyForRestore(t *testing.T) {
	tests := map[string]struct {
		dataEngine longhorn.DataEngineType
		modes      map[string]longhorn.ReplicaMode
		expected   bool
	}{
		"v2 all replicas RW": {
			dataEngine: longhorn.DataEngineTypeV2,
			modes: map[string]longhorn.ReplicaMode{
				"r1": longhorn.ReplicaModeRW,
				"r2": longhorn.ReplicaModeRW,
			},
			expected: true,
		},
		"v2 rebuilding replica": {
			dataEngine: longhorn.DataEngineTypeV2,
			modes: map[string]longhorn.ReplicaMode{
				"r1": longhorn.ReplicaModeRW,
				"r2": longhorn.ReplicaModeWO,
			},
			expected: false,
		},
		"v2 error replica": {
			dataEngine: longhorn.DataEngineTypeV2,
			modes: map[string]longhorn.ReplicaMode{
				"r1": longhorn.ReplicaModeRW,
				"r2": longhorn.ReplicaModeERR,
			},
			expected: false,
		},
		"v2 empty replica mode map": {
			// The engine itself rejects a restore when it has no replicas; this
			// check only waits for replicas that are still rebuilding.
			dataEngine: longhorn.DataEngineTypeV2,
			modes:      map[string]longhorn.ReplicaMode{},
			expected:   true,
		},
		"v1 rebuilding replica is not gated": {
			// A v1 restore volume keeps a restore-path replica WO until its first
			// completed restore. The restore must be allowed to start.
			dataEngine: longhorn.DataEngineTypeV1,
			modes: map[string]longhorn.ReplicaMode{
				"r1": longhorn.ReplicaModeRW,
				"r2": longhorn.ReplicaModeWO,
			},
			expected: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			engine := &longhorn.Engine{
				Spec:   longhorn.EngineSpec{InstanceSpec: longhorn.InstanceSpec{DataEngine: tc.dataEngine}},
				Status: longhorn.EngineStatus{ReplicaModeMap: tc.modes},
			}
			require.New(t).Equal(tc.expected, areV2ReplicasReadyForRestore(logrus.StandardLogger(), engine))
		})
	}
}

func TestShouldAllowEngineImageUpgrade(t *testing.T) {
	shouldAllowEngineImageUpgrade := func(sourceGitCommit, targetGitCommit, targetImage string) bool {
		return sourceGitCommit != targetGitCommit || isRevisionedEngineImage(targetImage)
	}

	tests := map[string]struct {
		sourceGitCommit string
		targetGitCommit string
		targetImage     string
		expected        bool
	}{
		"same commit and regular release tag is blocked": {
			sourceGitCommit: "same-commit",
			targetGitCommit: "same-commit",
			targetImage:     "dp.apps.rancher.io/containers/longhorn-engine:1.10.2",
			expected:        false,
		},
		"same commit and revisioned release tag is allowed": {
			sourceGitCommit: "same-commit",
			targetGitCommit: "same-commit",
			targetImage:     "dp.apps.rancher.io/containers/longhorn-engine:1.10.2-4.12",
			expected:        true,
		},
		"same commit and master head tag is blocked": {
			sourceGitCommit: "same-commit",
			targetGitCommit: "same-commit",
			targetImage:     "longhornio/longhorn-engine:master-head",
			expected:        false,
		},
		"same commit and revisioned release tag with registry port is allowed": {
			sourceGitCommit: "same-commit",
			targetGitCommit: "same-commit",
			targetImage:     "registry:5000/longhorn-engine:1.10.2-1.1",
			expected:        true,
		},
		"different commit and regular release tag is allowed": {
			sourceGitCommit: "old-commit",
			targetGitCommit: "new-commit",
			targetImage:     "dp.apps.rancher.io/containers/longhorn-engine:1.10.3",
			expected:        true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.expected, shouldAllowEngineImageUpgrade(tc.sourceGitCommit, tc.targetGitCommit, tc.targetImage))
		})
	}
}

func TestVerifyCompletedRebuild(t *testing.T) {
	newMonitor := func() *EngineMonitor {
		logger := logrus.New()
		logger.Out = io.Discard
		return &EngineMonitor{logger: logger}
	}

	const (
		replicaRW = "replica-rw"
		replicaWO = "replica-wo"
		addrRW    = "10.0.0.1:10000"
		addrWO    = "10.0.0.2:10000"
		urlRW     = "tcp://" + addrRW
		urlWO     = "tcp://" + addrWO
	)

	type testCase struct {
		rebuildStatus     map[string]*longhorn.RebuildStatus
		replicaModeMap    map[string]longhorn.ReplicaMode
		addressReplicaMap map[string]string
		verifyErr         error
		expectVerified    []string // replica names we expect ReplicaRebuildVerify to be called for
	}

	tests := map[string]testCase{
		// The core fix: replica finished rebuilding while the gRPC connection to the sync agent
		// was interrupted. reloadAndVerify was never called, so the replica is stuck in WO.
		"completed rebuild with WO replica triggers verify": {
			rebuildStatus: map[string]*longhorn.RebuildStatus{
				urlWO: {State: engineapi.ProcessStateComplete, IsRebuilding: false},
			},
			replicaModeMap:    map[string]longhorn.ReplicaMode{replicaWO: longhorn.ReplicaModeWO},
			addressReplicaMap: map[string]string{addrWO: replicaWO},
			expectVerified:    []string{replicaWO},
		},
		// Rebuild still in progress — must not call verify yet.
		"in-progress rebuild is skipped": {
			rebuildStatus: map[string]*longhorn.RebuildStatus{
				urlWO: {State: engineapi.ProcessStateInProgress, IsRebuilding: true},
			},
			replicaModeMap:    map[string]longhorn.ReplicaMode{replicaWO: longhorn.ReplicaModeWO},
			addressReplicaMap: map[string]string{addrWO: replicaWO},
			expectVerified:    nil,
		},
		// Replica already in RW (normal rebuild path succeeded) — must not call verify again.
		"completed rebuild with RW replica is skipped": {
			rebuildStatus: map[string]*longhorn.RebuildStatus{
				urlRW: {State: engineapi.ProcessStateComplete, IsRebuilding: false},
			},
			replicaModeMap:    map[string]longhorn.ReplicaMode{replicaRW: longhorn.ReplicaModeRW},
			addressReplicaMap: map[string]string{addrRW: replicaRW},
			expectVerified:    nil,
		},
		// Verify fails (e.g. connection still flaky) — must only warn, not return error,
		// so the next monitor poll cycle can retry instead of setting the replica to ERR.
		"verify failure is logged but not returned": {
			rebuildStatus: map[string]*longhorn.RebuildStatus{
				urlWO: {State: engineapi.ProcessStateComplete, IsRebuilding: false},
			},
			replicaModeMap:    map[string]longhorn.ReplicaMode{replicaWO: longhorn.ReplicaModeWO},
			addressReplicaMap: map[string]string{addrWO: replicaWO},
			verifyErr:         errors.New("connection refused"),
			expectVerified:    []string{replicaWO},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert := require.New(t)

			proxy := &mockEngineClientProxy{
				EngineSimulator: &engineapi.EngineSimulator{},
				verifyErr:       tc.verifyErr,
			}
			engine := &longhorn.Engine{
				Status: longhorn.EngineStatus{
					ReplicaModeMap: tc.replicaModeMap,
				},
			}

			newMonitor().verifyCompletedRebuild(engine, tc.addressReplicaMap, tc.rebuildStatus, proxy)
			assert.ElementsMatch(tc.expectVerified, proxy.verifyCalled, "ReplicaRebuildVerify call mismatch")
		})
	}
}

func TestHandleRestoreError(t *testing.T) {
	const replicaAddress = "tcp://10.0.0.1:10000"
	const lockConflictMessage = "failed to restore backup data cifs://backup-target?backup=backup-1&volume=volume-1: rpc error: code = Unknown desc = error starting backup restore: error initiating incremental backup restore: failed to acquire lock backupstore/volumes/aa/bb/volume-1/locks/lock-1234.lck when performing backup create/restore, please try again later"
	const terminalMessage = "failed to restore backup data: checksum mismatch"

	tests := map[string]struct {
		message         string
		expectError     string
		expectInBackoff bool
	}{
		// A concurrent deletion/retention lock only blocks the restore temporarily. Recording it
		// would fail every restoring replica and leave the DR volume Faulted.
		"backupstore lock conflict is retried": {
			message:         lockConflictMessage,
			expectError:     "",
			expectInBackoff: true,
		},
		"terminal restore error is recorded": {
			message:         terminalMessage,
			expectError:     replicaAddress + ": " + terminalMessage,
			expectInBackoff: false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert := require.New(t)

			logger := logrus.New()
			logger.Out = io.Discard
			engine := &longhorn.Engine{}
			engine.Name = "engine"
			backoff := flowcontrol.NewBackOff(time.Second, time.Minute)
			rsMap := map[string]*longhorn.RestoreStatus{replicaAddress: {}}

			err := imclient.TaskError{ReplicaErrors: []imclient.ReplicaError{
				{Address: replicaAddress, Message: tc.message},
			}}

			assert.NoError(handleRestoreError(logger, engine, rsMap, backoff, err))
			assert.Equal(tc.expectError, rsMap[replicaAddress].Error, "restore status error")
			assert.Equal(tc.expectInBackoff, backoff.IsInBackOffSinceUpdate(engine.Name, time.Now()), "restore backoff")
		})
	}
}

// When the operations before `rc.rebuildProxy.ReplicaAdd` take longer than the rebuild timeout, a
// second rebuild goroutine can be started for the same replica. The loser of that race gets
// "replica already exists at address ..." back from the engine, which means the replica is being
// rebuilt by the winning goroutine rather than that anything is wrong with it.
func TestIsReplicaAddressExistError(t *testing.T) {
	tests := map[string]struct {
		err      error
		expected bool
	}{
		"nil error": {
			err:      nil,
			expected: false,
		},
		"unrelated error": {
			err:      errors.New("connection refused"),
			expected: false,
		},
		// The literal message longhorn-engine builds in pkg/controller/control.go. Hard-coded on
		// purpose: the matcher is only useful while it still matches what the engine emits.
		"error message from the engine": {
			err:      errors.New("replica already exists at address tcp://10.0.0.1:10000"),
			expected: true,
		},
		"wrapped error from the proxy": {
			err: errors.Wrap(errors.New("rpc error: code = Unknown desc = replica already exists at address tcp://10.42.0.15:10000"),
				"failed to add replica tcp://10.42.0.15:10000 for volume"),
			expected: true,
		},
		// The replica is genuinely gone, so the rebuild failure has to be cleaned up as usual.
		"replica missing at address": {
			err:      errors.New("replica does not exist at address tcp://10.0.0.1:10000"),
			expected: false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.expected, isReplicaAddressExistError(tc.err))
		})
	}
}
func TestHandleRebuildFailure(t *testing.T) {
	const (
		addr       = "10.0.0.1:10000"
		replicaURL = "tcp://" + addr
	)

	type testCase struct {
		rebuildErr          error
		engineOwner         string   // Status.OwnerID of the engine when the failure is handled
		expectRemoved       []string // replica names we expect ReplicaRemove to be called for
		expectReplicaFailed bool
	}

	tests := map[string]testCase{
		// The losing rebuild goroutine must leave the replica alone. Removing it from the engine or
		// marking it failed would tear down the rebuild the winning goroutine is running.
		"replica already exists at address is left alone": {
			rebuildErr:          errors.New("proxyServer=10.0.0.1:8501 destination=10.0.0.1:10000: failed to add replica tcp://10.0.0.1:10000 for volume: rpc error: code = Unknown desc = replica already exists at address tcp://10.0.0.1:10000"),
			engineOwner:         TestNode1,
			expectRemoved:       nil,
			expectReplicaFailed: false,
		},
		// Every other rebuild failure still has to clean up the half-added replica.
		"other rebuild failure is cleaned up": {
			rebuildErr:          errors.New("connection refused"),
			engineOwner:         TestNode1,
			expectRemoved:       []string{TestReplicaName},
			expectReplicaFailed: true,
		},
		// The engine was taken over by another node while this rebuild goroutine was running. The new
		// owner starts its own rebuild for the same replica, so a failure of the stale goroutine must not
		// remove that replica from the engine or mark it failed.
		"rebuild failure after the engine changed owner is left to the new owner": {
			rebuildErr:          errors.New("connection refused"),
			engineOwner:         TestNode2,
			expectRemoved:       nil,
			expectReplicaFailed: false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert := require.New(t)
			datastore.SkipListerCheck = true

			kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
			lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
			informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)

			ec := &EngineController{
				baseController: newBaseController("longhorn-engine", logrus.New()),
				controllerID:   TestNode1,
				ds:             datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories),
				eventRecorder:  record.NewFakeRecorder(100),
				backoff:        flowcontrol.NewBackOff(time.Second*10, time.Minute*5),
			}

			engine := &longhorn.Engine{
				ObjectMeta: metav1.ObjectMeta{Name: TestEngineName, Namespace: TestNamespace},
				Spec: longhorn.EngineSpec{
					InstanceSpec: longhorn.InstanceSpec{VolumeName: TestVolumeName},
				},
				Status: longhorn.EngineStatus{
					InstanceStatus: longhorn.InstanceStatus{OwnerID: tc.engineOwner},
				},
			}
			eIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
			assert.NoError(eIndexer.Add(engine))
			replica := &longhorn.Replica{
				ObjectMeta: metav1.ObjectMeta{Name: TestReplicaName, Namespace: TestNamespace},
				Spec: longhorn.ReplicaSpec{
					InstanceSpec: longhorn.InstanceSpec{
						VolumeName:  TestVolumeName,
						NodeID:      TestNode1,
						DesireState: longhorn.InstanceStateRunning,
					},
				},
			}
			_, err := lhClient.LonghornV1beta2().Replicas(TestNamespace).Create(context.TODO(), replica, metav1.CreateOptions{})
			assert.NoError(err)

			logger := logrus.New()
			logger.Out = io.Discard
			proxy := &mockEngineClientProxy{EngineSimulator: &engineapi.EngineSimulator{}}

			ec.handleRebuildFailure(logrus.NewEntry(logger), engine, nil, TestReplicaName, addr, replicaURL, replica, proxy, tc.rebuildErr)

			assert.ElementsMatch(tc.expectRemoved, proxy.removeCalled, "ReplicaRemove call mismatch")

			updated, err := lhClient.LonghornV1beta2().Replicas(TestNamespace).Get(context.TODO(), TestReplicaName, metav1.GetOptions{})
			assert.NoError(err)
			if tc.expectReplicaFailed {
				assert.Equal(longhorn.InstanceStateStopped, updated.Spec.DesireState)
				assert.NotEmpty(updated.Spec.FailedAt)
			} else {
				assert.Equal(longhorn.InstanceStateRunning, updated.Spec.DesireState)
				assert.Empty(updated.Spec.FailedAt)
			}
		})
	}
}

func TestSyncSnapshotCRs(t *testing.T) {
	const snapName = "snap-1"

	type testCase struct {
		active          bool
		snapshots       map[string]*longhorn.SnapshotInfo
		expectCRDeleted bool
	}

	tests := map[string]testCase{
		// A v2 switchover target engine is inactive and has not fetched snapshots yet.
		// It must not delete the CRs, otherwise the snapshot controller removes the snapshots.
		"inactive engine keeps snapshot CRs": {
			active:          false,
			snapshots:       map[string]*longhorn.SnapshotInfo{},
			expectCRDeleted: false,
		},
		"active engine without fetched snapshots keeps snapshot CRs": {
			active:          true,
			snapshots:       nil,
			expectCRDeleted: false,
		},
		"active engine deletes CR of snapshot missing from engine": {
			active:          true,
			snapshots:       map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: {Name: etypes.VolumeHeadName}},
			expectCRDeleted: true,
		},
		"active engine keeps CR of snapshot reported by engine": {
			active: true,
			snapshots: map[string]*longhorn.SnapshotInfo{
				snapName:              {Name: snapName},
				etypes.VolumeHeadName: {Name: etypes.VolumeHeadName},
			},
			expectCRDeleted: false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert := require.New(t)
			datastore.SkipListerCheck = true

			kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
			lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
			informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)

			logger := logrus.New()
			logger.Out = io.Discard
			ec := &EngineController{
				baseController: newBaseController("longhorn-engine", logger),
				ds:             datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories),
			}

			volume := &longhorn.Volume{ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace}}
			vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
			assert.NoError(vIndexer.Add(volume))

			snapshot := &longhorn.Snapshot{
				ObjectMeta: metav1.ObjectMeta{
					Name:      snapName,
					Namespace: TestNamespace,
					Labels:    types.GetVolumeLabels(TestVolumeName),
				},
				Spec:   longhorn.SnapshotSpec{Volume: TestVolumeName},
				Status: longhorn.SnapshotStatus{CreationTime: "2026-01-01T00:00:00Z"},
			}
			snapshot, err := lhClient.LonghornV1beta2().Snapshots(TestNamespace).Create(context.TODO(), snapshot, metav1.CreateOptions{})
			assert.NoError(err)
			sIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Snapshots().Informer().GetIndexer()
			assert.NoError(sIndexer.Add(snapshot))

			engine := &longhorn.Engine{
				ObjectMeta: metav1.ObjectMeta{Name: TestEngineName, Namespace: TestNamespace},
				Spec: longhorn.EngineSpec{
					InstanceSpec: longhorn.InstanceSpec{VolumeName: TestVolumeName},
					Active:       tc.active,
				},
				Status: longhorn.EngineStatus{Snapshots: tc.snapshots},
			}
			eIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
			assert.NoError(eIndexer.Add(engine))

			assert.NoError(ec.syncSnapshotCRs(engine.Name))

			_, err = lhClient.LonghornV1beta2().Snapshots(TestNamespace).Get(context.TODO(), snapName, metav1.GetOptions{})
			if tc.expectCRDeleted {
				assert.True(apierrors.IsNotFound(err), "expected snapshot CR to be deleted, got %v", err)
			} else {
				assert.NoError(err)
			}
		})
	}
}

func newTestEngineControllerForLocal(t *testing.T) (*EngineController, *util.InformerFactories) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	ec, err := NewEngineController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, nil,
		TestNamespace, TestNode1, util.NewAtomicCounter(), NewSnapshotConcurrentLimiter())
	require.NoError(t, err)
	return ec, informerFactories
}

func newRunningLocalEngine() *longhorn.Engine {
	return &longhorn.Engine{
		ObjectMeta: metav1.ObjectMeta{Name: "test-engine-1", Namespace: TestNamespace},
		Spec: longhorn.EngineSpec{
			InstanceSpec: longhorn.InstanceSpec{
				VolumeName: "test-volume-1",
				NodeID:     TestNode1,
				DataEngine: longhorn.DataEngineTypeLocal,
				VolumeSize: 2 * 1024 * 1024 * 1024,
			},
			ReplicaAddressMap: map[string]string{"test-replica-1": ""},
		},
		Status: longhorn.EngineStatus{
			InstanceStatus: longhorn.InstanceStatus{
				CurrentState:        longhorn.InstanceStateRunning,
				InstanceManagerName: "instance-manager-1",
			},
			CurrentSize: 1 * 1024 * 1024 * 1024,
		},
	}
}

// TestSyncLocalEngineEndpointSurvivesExpansionFailure pins the status-drop
// fix: a failing expansion must not prevent the endpoint computed in the
// same sync from being published, and must surface through
// LastExpansionError instead of an error that discards the status update.
func TestSyncLocalEngineEndpointSurvivesExpansionFailure(t *testing.T) {
	ec, factories := newTestEngineControllerForLocal(t)
	indexers := factories.LhInformerFactory.Longhorn().V1beta2()

	im := &longhorn.InstanceManager{
		ObjectMeta: metav1.ObjectMeta{Name: "instance-manager-1", Namespace: TestNamespace},
		Spec:       longhorn.InstanceManagerSpec{NodeID: TestNode1, DataEngine: longhorn.DataEngineTypeLocal},
		Status: longhorn.InstanceManagerStatus{
			CurrentState: longhorn.InstanceManagerStateRunning,
			InstanceEngines: map[string]longhorn.InstanceProcess{
				"test-engine-1": {Status: longhorn.InstanceProcessStatus{Endpoint: "/dev/longhorn-vg-a/lv-1"}},
			},
		},
	}
	require.NoError(t, indexers.InstanceManagers().Informer().GetIndexer().Add(im))
	replica := &longhorn.Replica{
		ObjectMeta: metav1.ObjectMeta{Name: "test-replica-1", Namespace: TestNamespace},
		Spec: longhorn.ReplicaSpec{
			InstanceSpec: longhorn.InstanceSpec{VolumeName: "test-volume-1", NodeID: TestNode1, DataEngine: longhorn.DataEngineTypeLocal},
			DiskID:       "disk-uuid-1",
		},
	}
	require.NoError(t, indexers.Replicas().Informer().GetIndexer().Add(replica))
	// The node has no ready disk with the replica's DiskID, so the
	// expansion fails before reaching the instance manager.
	node := &longhorn.Node{ObjectMeta: metav1.ObjectMeta{Name: TestNode1, Namespace: TestNamespace}}
	require.NoError(t, indexers.Nodes().Informer().GetIndexer().Add(node))

	engine := newRunningLocalEngine()
	require.NoError(t, ec.syncLocalEngineEndpoint(engine))
	ec.syncLocalEngineExpansion(engine)

	require.Equal(t, "/dev/longhorn-vg-a/lv-1", engine.Status.Endpoint, "the endpoint must be published although the expansion failed")
	require.Contains(t, engine.Status.LastExpansionError, "LVM disk", "the expansion failure must be recorded for the user")
	require.NotEmpty(t, engine.Status.LastExpansionFailedAt)
	require.Equal(t, int64(1*1024*1024*1024), engine.Status.CurrentSize)
}

// TestSyncLocalEngineExpansionClearsRecordedFailure checks that a settled
// size clears a previously recorded expansion failure.
func TestSyncLocalEngineExpansionClearsRecordedFailure(t *testing.T) {
	ec, _ := newTestEngineControllerForLocal(t)

	engine := newRunningLocalEngine()
	engine.Status.CurrentSize = engine.Spec.VolumeSize
	engine.Status.LastExpansionError = "stale"
	engine.Status.LastExpansionFailedAt = "sometime"

	ec.syncLocalEngineExpansion(engine)

	require.Empty(t, engine.Status.LastExpansionError)
	require.Empty(t, engine.Status.LastExpansionFailedAt)
}

// TestIsReusedReplicaRebuild pins how the rebuild target is told apart as a reused failed replica
// (longhorn/longhorn#11113). A purge before a reuse rebuild renames the snapshot that holds the data on the
// healthy replicas only, so the rebuild deletes the reused replica's valid copy and sends it again.
// A fresh replacement replica has no data to lose and is created with RebuildRetryCount at the maximum,
// so the retry count alone cannot tell the two apart.
func TestIsReusedReplicaRebuild(t *testing.T) {
	tests := []struct {
		name     string
		replica  longhorn.Replica
		expected bool
	}{
		{
			name: "reused after the first failure",
			replica: longhorn.Replica{Spec: longhorn.ReplicaSpec{
				RebuildRetryCount: 1, LastHealthyAt: "2026-12-01T00:00:00Z"}},
			expected: true,
		},
		{
			// The reuse that makes the count reach the maximum is still a reuse.
			name: "reused at the maximum retry count",
			replica: longhorn.Replica{Spec: longhorn.ReplicaSpec{
				RebuildRetryCount: scheduler.FailedReplicaMaxRetryCount, LastHealthyAt: "2026-12-01T00:00:00Z"}},
			expected: true,
		},
		{
			name: "fresh replacement replica, never read/write",
			replica: longhorn.Replica{Spec: longhorn.ReplicaSpec{
				RebuildRetryCount: scheduler.FailedReplicaMaxRetryCount}},
			expected: false,
		},
		{
			name: "healthy replica",
			replica: longhorn.Replica{Spec: longhorn.ReplicaSpec{
				HealthyAt: "2026-12-01T00:00:00Z", LastHealthyAt: "2026-12-01T00:00:00Z"}},
			expected: false,
		},
		{
			name: "failed replica waiting to be reused",
			replica: longhorn.Replica{Spec: longhorn.ReplicaSpec{
				FailedAt: "2026-12-01T00:00:00Z", RebuildRetryCount: 1, LastHealthyAt: "2026-12-01T00:00:00Z"}},
			expected: false,
		},
		{
			name: "no rebuild retry yet",
			replica: longhorn.Replica{Spec: longhorn.ReplicaSpec{
				LastHealthyAt: "2026-12-01T00:00:00Z"}},
			expected: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, isReusedReplicaRebuild(&tc.replica))
		})
	}
}

// A rebuild takes a snapshot before it syncs anything. When the volume is at its snapshot capacity the engine refuses
// that snapshot and the rebuild fails, so the purge before the rebuild must not be skipped for a reused replica: it
// may free a slot, as it did before the purge was skipped (longhorn/longhorn#11113).
func TestIsSnapshotCapacityReached(t *testing.T) {
	snapshots := func(user, removed int) map[string]*longhorn.SnapshotInfo {
		result := map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: {Name: etypes.VolumeHeadName}}
		for i := 0; i < user; i++ {
			name := fmt.Sprintf("user-%d", i)
			result[name] = &longhorn.SnapshotInfo{Name: name, UserCreated: true}
		}
		for i := 0; i < removed; i++ {
			name := fmt.Sprintf("removed-%d", i)
			result[name] = &longhorn.SnapshotInfo{Name: name, Removed: true}
		}
		return result
	}

	tests := []struct {
		name         string
		limit        int
		snaps        map[string]*longhorn.SnapshotInfo
		listingError string
		backingImage bool
		expected     bool
	}{
		{name: "room left", limit: 10, snaps: snapshots(3, 2), expected: false},
		{name: "snapshot max count reached", limit: 3, snaps: snapshots(3, 0), expected: true},
		{
			// Removed snapshots do not count against the max count, so a purge would not make more room.
			name: "removed snapshots do not count", limit: 3, snaps: snapshots(2, 5), expected: false,
		},
		{
			name: "no max count set", limit: 0, snaps: snapshots(100, 0), expected: false,
		},
		{
			// 100 snapshots, 148 removed snapshots and the head are 249 disks: one more is allowed.
			name: "one below the maximum total", limit: types.MaxSnapshotNum, snaps: snapshots(100, 148), expected: false,
		},
		{
			// The removed disks count against the maximum total: a purge deletes them and makes room.
			name: "maximum total reached by removed snapshots", limit: types.MaxSnapshotNum, snaps: snapshots(100, 149), expected: true,
		},
		{
			// The listing has no backing file, but the replica of a backing-image volume has it: 248 listed disks and the
			// backing file are 249 disks, so one more is allowed.
			name: "one below the maximum total with the backing file", limit: types.MaxSnapshotNum, snaps: snapshots(100, 147), backingImage: true, expected: false,
		},
		{
			// 249 listed disks and the backing file are 250 disks, so the rebuild snapshot is refused. A removed snapshot can be purged.
			name: "maximum total reached with the backing file", limit: types.MaxSnapshotNum, snaps: snapshots(100, 148), backingImage: true, expected: true,
		},
		{
			// The engine counts the backing file of a backing-image volume as a snapshot: with 2 visible snapshots its count
			// usage is 3, so a limit of 3 refuses the rebuild snapshot, and a purge may free a snapshot that is removable.
			name: "backing file counts against the max count", limit: 3, snaps: snapshots(2, 0), backingImage: true, expected: true,
		},
		{name: "without a backing image the same snapshots fit", limit: 3, snaps: snapshots(2, 0), expected: false},
		{
			// A failed listing keeps the map of an earlier poll: after the last free slot was used, it still shows room.
			name: "failed listing with a stale map", limit: 3, snaps: snapshots(1, 0), listingError: "rpc error: unavailable", expected: true,
		},
		{name: "no snapshots reported yet", limit: 10, snaps: nil, expected: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			engine := &longhorn.Engine{
				Spec:   longhorn.EngineSpec{SnapshotMaxCount: tc.limit},
				Status: longhorn.EngineStatus{Snapshots: tc.snaps, SnapshotsError: tc.listingError},
			}
			require.Equal(t, tc.expected, isSnapshotCapacityReached(engine, tc.backingImage))
		})
	}
}

// TestShouldSkipPreRebuildPurge ties the two conditions together: the purge is skipped only for a reused replica of a
// volume that still has room for the rebuild snapshot.
func TestShouldSkipPreRebuildPurge(t *testing.T) {
	reused := &longhorn.Replica{Spec: longhorn.ReplicaSpec{RebuildRetryCount: 1, LastHealthyAt: "2026-12-01T00:00:00Z"}}
	fresh := &longhorn.Replica{Spec: longhorn.ReplicaSpec{RebuildRetryCount: scheduler.FailedReplicaMaxRetryCount}}
	roomy := &longhorn.Engine{
		Spec:   longhorn.EngineSpec{SnapshotMaxCount: 10},
		Status: longhorn.EngineStatus{Snapshots: map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: {Name: etypes.VolumeHeadName}}},
	}
	full := &longhorn.Engine{
		Spec: longhorn.EngineSpec{SnapshotMaxCount: 1},
		Status: longhorn.EngineStatus{Snapshots: map[string]*longhorn.SnapshotInfo{
			etypes.VolumeHeadName: {Name: etypes.VolumeHeadName},
			"user":                {Name: "user", UserCreated: true},
		}},
	}

	stale := roomy.DeepCopy()
	stale.Status.SnapshotsError = "rpc error: unavailable"
	v1 := roomy.DeepCopy()
	v1.Spec.DataEngine = longhorn.DataEngineTypeV1
	v2 := roomy.DeepCopy()
	v2.Spec.DataEngine = longhorn.DataEngineTypeV2

	require.True(t, shouldSkipPreRebuildPurge(reused, v1, false), "a reused replica of a v1 volume with room keeps its data in sync")
	require.False(t, shouldSkipPreRebuildPurge(reused, v2, false), "a v2 volume is not covered by the fix and keeps the purge")
	require.False(t, shouldSkipPreRebuildPurge(reused, full, false), "at the snapshot capacity the rebuild needs the purge to make room")
	require.False(t, shouldSkipPreRebuildPurge(reused, stale, false), "the usage is unknown after a failed listing, so the purge stays")
	require.False(t, shouldSkipPreRebuildPurge(fresh, roomy, false), "a fresh replacement replica has no data to keep")
}

// The engine also refuses the rebuild snapshot when the head file is larger than what is left of the snapshot max size
// of the volume, whatever the counts are. The counts of these cases stay far below any limit, so only the bytes decide.
func TestIsSnapshotCapacityReachedByBytes(t *testing.T) {
	const gib = int64(1) << 30

	// The engine sums the chain from volume-head through the parents, so every snapshot has a parent.
	snapshot := func(parent, size string, removed bool) *longhorn.SnapshotInfo {
		return &longhorn.SnapshotInfo{Parent: parent, Size: size, Removed: removed, UserCreated: !removed}
	}
	head := func(parent string, size int64) *longhorn.SnapshotInfo {
		return &longhorn.SnapshotInfo{Parent: parent, Size: strconv.FormatInt(size, 10)}
	}
	size := func(n int64) string { return strconv.FormatInt(n, 10) }

	tests := []struct {
		name         string
		limit        int64
		snaps        map[string]*longhorn.SnapshotInfo
		backingImage bool
		expected     bool
	}{
		{
			name:     "no size limit",
			limit:    0,
			snaps:    map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: head("a", 100*gib), "a": snapshot("", size(100*gib), false)},
			expected: false,
		},
		{
			name:     "head fits in what is left",
			limit:    10 * gib,
			snaps:    map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: head("a", gib), "a": snapshot("", size(8*gib), false)},
			expected: false,
		},
		{
			// 9 GiB used and a 2 GiB head with a 10 GiB limit: the counts are low, but the add fails.
			name:     "head is larger than what is left",
			limit:    10 * gib,
			snaps:    map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: head("a", 2*gib), "a": snapshot("", size(9*gib), false)},
			expected: true,
		},
		{
			// The engine refuses only a head that is larger than what is left.
			name:     "head is as large as what is left",
			limit:    10 * gib,
			snaps:    map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: head("a", 2*gib), "a": snapshot("", size(8*gib), false)},
			expected: false,
		},
		{
			name:  "removed snapshots do not use the limit",
			limit: 10 * gib,
			snaps: map[string]*longhorn.SnapshotInfo{
				etypes.VolumeHeadName: head("a", 2*gib),
				"a":                   snapshot("b", size(5*gib), false),
				"b":                   snapshot("", size(50*gib), true),
			},
			expected: false,
		},
		{
			// "old" is a snapshot of a branch that the head no longer descends from. The engine does not add it to the usage.
			name:  "the snapshots of an inactive branch do not use the limit",
			limit: 10 * gib,
			snaps: map[string]*longhorn.SnapshotInfo{
				etypes.VolumeHeadName: head("a", 2*gib),
				"a":                   snapshot("", size(5*gib), false),
				"old":                 snapshot("", size(50*gib), false),
			},
			expected: false,
		},
		{
			name:  "a link to a snapshot that is not listed keeps the purge",
			limit: 10 * gib,
			snaps: map[string]*longhorn.SnapshotInfo{
				etypes.VolumeHeadName: head("a", gib),
				"a":                   snapshot("missing", size(gib), false),
			},
			expected: true,
		},
		{
			name:  "a cycle in the chain keeps the purge",
			limit: 10 * gib,
			snaps: map[string]*longhorn.SnapshotInfo{
				etypes.VolumeHeadName: head("a", gib),
				"a":                   snapshot("b", size(gib), false),
				"b":                   snapshot("a", size(gib), false),
			},
			expected: true,
		},
		{
			name:     "a size that cannot be read keeps the purge",
			limit:    10 * gib,
			snaps:    map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: head("a", gib), "a": snapshot("", "", false)},
			expected: true,
		},
		{
			// The engine adds the actual size of the backing file to the usage, which the listing does not have.
			name:         "a backing image keeps the purge when there is a size limit",
			limit:        10 * gib,
			snaps:        map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: head("a", gib), "a": snapshot("", size(gib), false)},
			backingImage: true,
			expected:     true,
		},
		{
			name:         "a backing image without a size limit",
			limit:        0,
			snaps:        map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: head("a", gib), "a": snapshot("", size(gib), false)},
			backingImage: true,
			expected:     false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			engine := &longhorn.Engine{
				Spec:   longhorn.EngineSpec{SnapshotMaxSize: tc.limit},
				Status: longhorn.EngineStatus{Snapshots: tc.snaps},
			}
			require.Equal(t, tc.expected, isSnapshotCapacityReached(engine, tc.backingImage))
		})
	}
}

// The messages are the ones of canDoSnapshot in longhorn-engine (pkg/controller/control.go), wrapped as the proxy and
// the instance manager pass them on.
func TestIsSnapshotCapacityError(t *testing.T) {
	tests := map[string]struct {
		err      error
		expected bool
	}{
		"nil":             {nil, false},
		"count":           {fmt.Errorf("snapshot count usage %d is equal or larger than snapshotMaxCount %d", 3, 3), true},
		"total":           {fmt.Errorf("snapshot count total is already too big: %v", 250), true},
		"size":            {fmt.Errorf("snapshot free space %d is not enough for head file %d", 1024, 4096), true},
		"wrapped by rpc":  {fmt.Errorf("failed to add replica tcp://10.0.0.1:10000: rpc error: code = Unknown desc = snapshot count usage 3 is equal or larger than snapshotMaxCount 3"), true},
		"other failure":   {fmt.Errorf("failed to add replica: connection refused"), false},
		"replica exists":  {fmt.Errorf("replica tcp://10.0.0.1:10000 already exists"), false},
		"snapshot failed": {fmt.Errorf("failed to create snapshot"), false},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.expected, isSnapshotCapacityError(tc.err))
		})
	}
}

// capacityRefusingProxy refuses the first ReplicaAdd for capacity and, at that moment, hands the engine to another
// controller. It records what the old owner still sends.
// With succeedFromAdd set, the ReplicaAdd calls from that number on succeed (the first call is number 1).
type capacityRefusingProxy struct {
	*mockEngineClientProxy
	onFirstAdd     func()
	succeedFromAdd int
	addCalls       int
	purgeCalls     int
	// calls is the order of the ReplicaAdd and SnapshotPurge calls.
	calls []string
	// purgeStatus is what the engine answers to a purge status request. Nil means that no replica is purging.
	purgeStatus func() (map[string]*longhorn.PurgeStatus, error)
}

func (p *capacityRefusingProxy) SnapshotPurgeStatus(_ engineapi.DataEngineObject) (map[string]*longhorn.PurgeStatus, error) {
	if p.purgeStatus == nil {
		return map[string]*longhorn.PurgeStatus{"replica-1": {IsPurging: false}}, nil
	}
	return p.purgeStatus()
}

func (p *capacityRefusingProxy) ReplicaAdd(_ engineapi.DataEngineObject, _, _ string, _, _ bool, _ *etypes.FileLocalSync, _, _ int64, _ *imrpc.LinkedCloneSource) error {
	p.addCalls++
	p.calls = append(p.calls, "ReplicaAdd")
	if p.addCalls == 1 && p.onFirstAdd != nil {
		p.onFirstAdd()
	}
	if p.succeedFromAdd > 0 && p.addCalls >= p.succeedFromAdd {
		return nil
	}
	return fmt.Errorf("snapshot count usage 3 is equal or larger than snapshotMaxCount 3")
}

func (p *capacityRefusingProxy) SnapshotPurge(_ engineapi.DataEngineObject) error {
	p.purgeCalls++
	p.calls = append(p.calls, "SnapshotPurge")
	return nil
}

// newReusedReplicaRebuild builds what runRebuild needs to rebuild a reused replica of a v1 volume that has room for the
// rebuild snapshot, so the purge before the rebuild is skipped. The tests set only what they are about.
// The wait for a purge polls every 2 * pollInterval.
// updateEngine replaces the engine that the controller reads, as the engine monitor does; the engine is rc.engine.
func newReusedReplicaRebuild(t *testing.T, pollInterval time.Duration) (
	ec *EngineController, rc *rebuildContext, proxy *capacityRefusingProxy, updateEngine func(*longhorn.Engine)) {
	t.Helper()
	datastore.SkipListerCheck = true
	oldInterval := EnginePollInterval
	EnginePollInterval = pollInterval
	t.Cleanup(func() { EnginePollInterval = oldInterval })

	ec, factories := newTestEngineControllerForLocal(t)
	volume := &longhorn.Volume{ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace}}
	require.NoError(t, factories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(volume))

	addr := "tcp://10.0.0.1:10000"
	engine := &longhorn.Engine{
		ObjectMeta: metav1.ObjectMeta{Name: TestEngineName, Namespace: TestNamespace},
		Spec: longhorn.EngineSpec{
			InstanceSpec:      longhorn.InstanceSpec{VolumeName: TestVolumeName, DesireState: longhorn.InstanceStateRunning},
			SnapshotMaxCount:  10,
			ReplicaAddressMap: map[string]string{TestReplicaName: addr},
		},
		Status: longhorn.EngineStatus{
			InstanceStatus: longhorn.InstanceStatus{OwnerID: TestNode1, CurrentState: longhorn.InstanceStateRunning},
			Snapshots:      map[string]*longhorn.SnapshotInfo{etypes.VolumeHeadName: {Name: etypes.VolumeHeadName}},
		},
	}
	indexer := factories.LhInformerFactory.Longhorn().V1beta2().Engines().Informer().GetIndexer()
	require.NoError(t, indexer.Add(engine))

	replica := &longhorn.Replica{
		ObjectMeta: metav1.ObjectMeta{Name: TestReplicaName, Namespace: TestNamespace},
		Spec: longhorn.ReplicaSpec{
			InstanceSpec:      longhorn.InstanceSpec{VolumeName: TestVolumeName, NodeID: TestNode1},
			RebuildRetryCount: 1,
			LastHealthyAt:     "2026-12-01T00:00:00Z",
		},
	}

	logger := logrus.New()
	logger.Out = io.Discard
	proxy = &capacityRefusingProxy{mockEngineClientProxy: &mockEngineClientProxy{EngineSimulator: &engineapi.EngineSimulator{}}}
	rc = &rebuildContext{
		log:           logrus.NewEntry(logger),
		engine:        engine,
		currentEngine: engine,
		rebuildProxy:  proxy,
		cleanupProxy:  proxy,
		replica:       replica,
		replicaName:   TestReplicaName,
		replicaURL:    addr,
		addr:          addr,
		autoCleanup:   true,
	}
	updateEngine = func(e *longhorn.Engine) { require.NoError(t, indexer.Update(e)) }
	return ec, rc, proxy, updateEngine
}

// engineOwnedByAnotherNode returns a copy of the engine that another controller owns, as after a takeover.
func engineOwnedByAnotherNode(engine *longhorn.Engine) *longhorn.Engine {
	moved := engine.DeepCopy()
	moved.Status.OwnerID = TestNode2
	return moved
}

// The retry after a capacity refusal purges the healthy replicas. A controller that lost the engine while the first
// ReplicaAdd ran must neither purge nor add again: the new owner rebuilds the replica.
func TestRunRebuildDoesNotPurgeAfterLosingEngineOwnership(t *testing.T) {
	ec, rc, proxy, updateEngine := newReusedReplicaRebuild(t, 50*time.Millisecond)
	proxy.onFirstAdd = func() { updateEngine(engineOwnedByAnotherNode(rc.engine)) }

	ec.runRebuild(rc, TestEngineName)

	require.Equal(t, 1, proxy.addCalls, "the former owner must not add the replica again")
	require.Equal(t, 0, proxy.purgeCalls, "the former owner must not purge the healthy replicas")
}

// The skip of the purge before the rebuild is a prediction. If the engine still refuses the rebuild snapshot for its
// capacity and this node keeps the engine, the rebuild purges the healthy replicas once and adds the replica again.
// Dropping the second ReplicaAdd, or the purge before it, must fail this test.
func TestRunRebuildPurgesAndAddsAgainAfterCapacityRefusal(t *testing.T) {
	ec, rc, proxy, _ := newReusedReplicaRebuild(t, 50*time.Millisecond)
	require.True(t, shouldSkipPreRebuildPurge(rc.replica, rc.engine, false), "the purge before the rebuild must be skipped for this setup")
	// The first ReplicaAdd is refused for capacity, the second one succeeds.
	proxy.succeedFromAdd = 2

	ec.runRebuild(rc, TestEngineName)

	require.Equal(t, 2, proxy.addCalls, "the replica is added again after the purge")
	// The last purge is the one after the successful rebuild. The one between the adds is the retry.
	require.Equal(t, []string{"ReplicaAdd", "SnapshotPurge", "ReplicaAdd", "SnapshotPurge"}, proxy.calls,
		"one purge between the refused add and the second add, then the purge after the rebuild")
}

// A purge that started a moment ago is not in the engine CR yet, because the engine monitor refreshes it only every few
// seconds. The wait asks the engine for the status after one poll tick (200ms here) and must not start the rebuild
// under that purge, which renames the snapshots of the healthy replicas and fails the rebuild.
func TestRunRebuildDoesNotStartUnderPurgeThatAppearsLate(t *testing.T) {
	ec, rc, proxy, updateEngine := newReusedReplicaRebuild(t, 100*time.Millisecond)

	// A purge starts 50ms after the rebuild does and ends at 250ms. The engine CR never shows it. The rebuild may add the
	// replica only after it ended.
	var purgeStarted, purgeEnded atomic.Bool
	proxy.purgeStatus = func() (map[string]*longhorn.PurgeStatus, error) {
		purging := purgeStarted.Load() && !purgeEnded.Load()
		return map[string]*longhorn.PurgeStatus{"replica-1": {IsPurging: purging}}, nil
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		purgeStarted.Store(true)
		time.Sleep(200 * time.Millisecond)
		purgeEnded.Store(true)
	}()

	var startedAtAdd, endedAtAdd bool
	proxy.onFirstAdd = func() {
		startedAtAdd, endedAtAdd = purgeStarted.Load(), purgeEnded.Load()
		// The retry after the capacity refusal ends the run: this node no longer owns the engine.
		updateEngine(engineOwnedByAnotherNode(rc.engine))
	}

	ec.runRebuild(rc, TestEngineName)

	require.Equal(t, 1, proxy.addCalls)
	require.True(t, startedAtAdd, "the replica must not be added before the purge that started a moment ago")
	require.True(t, endedAtAdd, "the replica must be added only after that purge ended")
	require.Equal(t, 0, proxy.purgeCalls, "the skip path must not start a purge")
}

// The engine monitor keeps the previous purge status when it fails to read the new one, so the engine CR can say that no
// purge runs while one does. The wait must not trust a status it cannot read: it keeps waiting, and the rebuild does not
// start under the purge. A purge that failed does not run, and must not block the rebuild.
func TestRunRebuildDefersToPurgeStatusItCannotRead(t *testing.T) {
	tests := map[string]struct {
		purgeStatus  func() (map[string]*longhorn.PurgeStatus, error)
		expectedAdds int
	}{
		"the status request fails": {
			purgeStatus:  func() (map[string]*longhorn.PurgeStatus, error) { return nil, fmt.Errorf("rpc error") },
			expectedAdds: 0,
		},
		"a replica could not be asked": {
			purgeStatus: func() (map[string]*longhorn.PurgeStatus, error) {
				return map[string]*longhorn.PurgeStatus{"replica-1": {Error: "failed to get snapshot purge status of replica-1: timeout"}}, nil
			},
			expectedAdds: 0,
		},
		"a purge is in progress": {
			purgeStatus: func() (map[string]*longhorn.PurgeStatus, error) {
				return map[string]*longhorn.PurgeStatus{"replica-1": {State: engineapi.ProcessStateInProgress}}, nil
			},
			expectedAdds: 0,
		},
		"a purge failed earlier": {
			purgeStatus: func() (map[string]*longhorn.PurgeStatus, error) {
				return map[string]*longhorn.PurgeStatus{"replica-1": {Error: "purge failed", State: engineapi.ProcessStateError}}, nil
			},
			expectedAdds: 1,
		},
	}

	for name, tc := range tests {
		tc := tc
		t.Run(name, func(t *testing.T) {
			ec, rc, proxy, updateEngine := newReusedReplicaRebuild(t, 100*time.Millisecond)
			// The engine CR holds a stale status that says that no purge runs.
			rc.engine.Status.PurgeStatus = map[string]*longhorn.PurgeStatus{"replica-1": {IsPurging: false}}
			updateEngine(rc.engine)
			proxy.purgeStatus = tc.purgeStatus
			// The rebuild ends by moving the engine: at the first add, or at 250ms if it still waits.
			proxy.onFirstAdd = func() { updateEngine(engineOwnedByAnotherNode(rc.engine)) }
			go func() {
				time.Sleep(250 * time.Millisecond)
				updateEngine(engineOwnedByAnotherNode(rc.engine))
			}()

			ec.runRebuild(rc, TestEngineName)

			require.Equal(t, tc.expectedAdds, proxy.addCalls)
			require.Equal(t, 0, proxy.purgeCalls, "the skip path must not start a purge")
		})
	}
}

// The purge before the rebuild is skipped for a reused replica, but a purge that is already running renames the snapshots
// of the healthy replicas, so the rebuild waits for it. If this node loses the engine during that wait, the wait must
// stop: the replica is not added and no purge is started. This is the only test of the owner check in the wait.
func TestRunRebuildStopsWaitingForPurgeWhenEngineOwnerChanges(t *testing.T) {
	// A purge is running and never ends in this test.
	ec, rc, proxy, updateEngine := newReusedReplicaRebuild(t, 100*time.Millisecond)
	proxy.purgeStatus = func() (map[string]*longhorn.PurgeStatus, error) {
		return map[string]*longhorn.PurgeStatus{"replica-1": {IsPurging: true}}, nil
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		updateEngine(engineOwnedByAnotherNode(rc.engine))
	}()

	ec.runRebuild(rc, TestEngineName)

	require.Equal(t, 0, proxy.addCalls, "the replica must not be added while a purge runs or after the engine moved")
	require.Equal(t, 0, proxy.purgeCalls, "the skip path must not start a purge")
}
