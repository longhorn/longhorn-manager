package recurringjob

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"sync"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/types"

	longhornclient "github.com/longhorn/longhorn-manager/client"
	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

const testVolumeJob = "snapshot-cleanup"

// volumeOperationsWithGetError is a VolumeOperations whose ById always fails,
// so the real startVolumeJob worker path returns an error.
type volumeOperationsWithGetError struct {
	longhornclient.VolumeOperations
	err error
}

func (o *volumeOperationsWithGetError) ById(string) (*longhornclient.Volume, error) {
	return nil, o.err
}

// volumeOperationsRebuilding is a VolumeOperations whose ById succeeds and
// returns a volume with an in-progress replica rebuild. ActionSnapshotPurge
// fails the test if called, since a purge must not be attempted while
// rebuilding.
type volumeOperationsRebuilding struct {
	longhornclient.VolumeOperations
	t                 *testing.T
	volumes           map[string]*longhornclient.Volume
	replicaRebuilding bool
}

func (o *volumeOperationsRebuilding) ById(id string) (*longhornclient.Volume, error) {
	return o.volumes[id], nil
}

func (o *volumeOperationsRebuilding) ActionSnapshotCRList(*longhornclient.Volume) (*longhornclient.SnapshotCRListOutput, error) {
	return &longhornclient.SnapshotCRListOutput{}, nil
}

func (o *volumeOperationsRebuilding) ActionSnapshotPurge(v *longhornclient.Volume) (*longhornclient.Volume, error) {
	if o.replicaRebuilding {
		o.t.Error("ActionSnapshotPurge must not be called while a replica is rebuilding")
		return nil, nil
	}
	return v, nil
}

// newAttachedRecurringVolume builds a healthy, attached volume carrying the
// recurring-job label so getVolumesBySelector/filterVolumesForJob select it.
func newAttachedRecurringVolume(name, jobName string) *longhorn.Volume {
	return &longhorn.Volume{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			Labels: map[string]string{
				types.GetRecurringJobLabelKey(types.LonghornLabelRecurringJob, jobName): types.LonghornLabelValueEnabled,
			},
		},
		Status: longhorn.VolumeStatus{
			State:      longhorn.VolumeStateAttached,
			Robustness: longhorn.VolumeRobustnessHealthy,
		},
	}
}

// TestStartVolumeJobsSkipsFailedVolumes verifies that a per-volume failure (for
// example, a rebuilding replica blocking snapshot purge) does not abort the
// whole sweep (longhorn/longhorn#13623): every volume is still attempted and
// each failure is surfaced in the logs. It also verifies that the sweep still
// returns a non-nil error so the process exits non-zero and Kubernetes applies
// the Job's OnFailure/backoff retry (longhorn/longhorn#13587).
func TestStartVolumeJobsSkipsFailedVolumes(t *testing.T) {
	assert := assert.New(t)

	allowDetached := &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name:      string(types.SettingNameAllowRecurringJobWhileVolumeDetached),
			Namespace: testNamespace,
		},
		Value: "true",
	}
	volA := newAttachedRecurringVolume("vol-a", testVolumeJob)
	volFail := newAttachedRecurringVolume("vol-fail", testVolumeJob)
	volC := newAttachedRecurringVolume("vol-c", testVolumeJob)

	lhClient := lhfake.NewSimpleClientset( // nolint: staticcheck
		runtime.Object(allowDetached), volA, volFail, volC)

	var logBuf bytes.Buffer
	logger := logrus.New()
	logger.SetOutput(&logBuf)

	job := &Job{
		lhClient:      lhClient,
		logger:        logger,
		eventRecorder: record.NewFakeRecorder(10),
		name:          testVolumeJob,
		namespace:     testNamespace,
		task:          longhorn.RecurringJobTypeSnapshotCleanup,
	}
	recurringJob := &longhorn.RecurringJob{
		ObjectMeta: metav1.ObjectMeta{Name: testVolumeJob, Namespace: testNamespace},
		Spec:       longhorn.RecurringJobSpec{Concurrency: 2},
	}

	// The engine's rebuild rejection, as it reaches startVolumeJob.
	rebuildErr := errors.New("cannot purge snapshots because tcp://10.0.0.1:10000 is rebuilding")

	var mu sync.Mutex
	attempted := []string{}
	startJob := func(_ *Job, _ *longhorn.RecurringJob, volumeName string, concurrentLimiter chan struct{}, _ []string) error {
		concurrentLimiter <- struct{}{}
		defer func() { <-concurrentLimiter }()

		mu.Lock()
		attempted = append(attempted, volumeName)
		mu.Unlock()

		if volumeName == "vol-fail" {
			return rebuildErr
		}
		return nil
	}

	err := startVolumeJobs(job, recurringJob, startJob)

	// A per-volume failure must not abort the sweep, but it must still be
	// propagated so the CronJob Job exits non-zero and Kubernetes can retry.
	assert.Error(err, "a failing volume must surface an error from the sweep")
	assert.ErrorIs(err, rebuildErr)

	sort.Strings(attempted)
	assert.Equal([]string{"vol-a", "vol-c", "vol-fail"}, attempted,
		"every selected volume must be attempted, including those after the failing one")

	// The failure is not silently swallowed: it is logged. The per-volume event is
	// intentionally left to the task-specific handlers to avoid duplicate events.
	logOutput := logBuf.String()
	assert.Contains(logOutput, "vol-fail")
	assert.Contains(logOutput, "Failed to run recurring job for volume")
}

const (
	namespace  = "longhorn-system"
	jobName    = "daily-backup"
	volumeName = "test-volume"
)

func newSetting() *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name:      string(types.SettingNameAllowRecurringJobWhileVolumeDetached),
			Namespace: namespace,
		},
		Value: "false",
	}
}

// TestStartVolumeJobs exercises StartVolumeJobs through the real startVolumeJob
// worker (not the seam), covering the new behavior end to end.
func TestStartVolumeJobs(t *testing.T) {
	newJob := func(api *longhornclient.RancherClient, objects ...runtime.Object) *Job {
		logger := logrus.New()
		logger.SetOutput(io.Discard)
		return &Job{
			api:           api,
			lhClient:      lhfake.NewSimpleClientset(objects...), // nolint: staticcheck
			logger:        logger,
			eventRecorder: record.NewFakeRecorder(10),
			name:          jobName,
			namespace:     namespace,
			task:          longhorn.RecurringJobTypeSnapshotCleanup,
		}
	}
	recurringJob := &longhorn.RecurringJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: namespace,
		},
		Spec: longhorn.RecurringJobSpec{Concurrency: 1},
	}

	t.Run("propagates a volume worker error", func(t *testing.T) {
		// A per-volume worker failure is logged and propagated so the sweep
		// returns non-nil and the process exits non-zero. Here the real worker
		// path fails at Volume.ById.
		volume := &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      volumeName,
				Namespace: namespace,
				Labels:    types.GetRecurringJobLabelValueMap(types.LonghornLabelRecurringJob, jobName),
			},
			Status: longhorn.VolumeStatus{State: longhorn.VolumeStateAttached},
		}
		job := newJob(&longhornclient.RancherClient{
			Volume: &volumeOperationsWithGetError{err: errors.New("volume API unavailable")},
		}, newSetting(), volume)

		err := StartVolumeJobs(job, recurringJob)

		assert.Error(t, err, "a per-volume worker error must be propagated")
	})

	t.Run("returns nil with no selected volumes", func(t *testing.T) {
		job := newJob(&longhornclient.RancherClient{}, newSetting())

		err := StartVolumeJobs(job, recurringJob)

		assert.NoError(t, err)
	})

	t.Run("does not select detached volumes for snapshot-cleanup when detached jobs are allowed", func(t *testing.T) {
		// longhorn/longhorn#14700: allow-recurring-job-while-volume-detached only
		// applies to snapshot and backup tasks. Any volume API call fails here, so
		// the sweep only succeeds if the detached volume is not selected.
		allowDetached := newSetting()
		allowDetached.Value = "true"
		volume := &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      volumeName,
				Namespace: namespace,
				Labels:    types.GetRecurringJobLabelValueMap(types.LonghornLabelRecurringJob, jobName),
			},
			Status: longhorn.VolumeStatus{State: longhorn.VolumeStateDetached},
		}
		job := newJob(&longhornclient.RancherClient{
			Volume: &volumeOperationsWithGetError{err: errors.New("detached volume must not be processed")},
		}, allowDetached, volume)

		err := StartVolumeJobs(job, recurringJob)

		assert.NoError(t, err)
	})

	t.Run("skips a volume with a rebuilding replica without failing the sweep", func(t *testing.T) {
		// a rebuild-in-progress error must be treated as a skip, not a per-volume failure,
		// so it must not cause StartVolumeJobs to return a non-nil error.
		volume := &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      volumeName,
				Namespace: namespace,
				Labels:    types.GetRecurringJobLabelValueMap(types.LonghornLabelRecurringJob, jobName),
			},
			Status: longhorn.VolumeStatus{
				State:      longhorn.VolumeStateAttached,
				Robustness: longhorn.VolumeRobustnessDegraded,
			},
		}

		clientVolume := &longhornclient.Volume{
			Name:          volumeName,
			State:         string(longhorn.VolumeStateAttached),
			RebuildStatus: []longhornclient.RebuildStatus{{IsRebuilding: true}},
		}

		job := newJob(&longhornclient.RancherClient{
			Volume: &volumeOperationsRebuilding{t: t, volumes: map[string]*longhornclient.Volume{volumeName: clientVolume}, replicaRebuilding: true},
		}, newSetting(), volume, recurringJob.DeepCopy())

		err := StartVolumeJobs(job, recurringJob)
		assert.NoError(t, err, "a rebuild-related skip must not fail the sweep")

		// skippedVolumes condition should be set to true in recurringJob.Status
		rj, err := job.lhClient.LonghornV1beta2().RecurringJobs(namespace).Get(context.Background(), recurringJob.Name, metav1.GetOptions{})
		if assert.NoError(t, err, "no error expected when getting a recurring job") {
			cond := types.GetCondition(rj.Status.Conditions, longhorn.RecurringJobConditionTypeVolumesSkipped)
			assert.Equal(t, longhorn.ConditionStatusTrue, cond.Status)
			assert.Equal(t, longhorn.RecurringJobConditionReasonReplicaRebuilding, cond.Reason)
			assert.Contains(t, cond.Message, ErrSnapshotPurgeSkipped.Error(), "expected snapshot purge skipped message")
			assert.Contains(t, cond.Message, volume.Name, "condition message should list the skipped volume")
		}
	})

	t.Run("lists every skipped volume in the condition", func(t *testing.T) {
		names := []string{"vol-c", "vol-a", "vol-b"}
		objs, clientVols := seedVolumesForJob(names, recurringJob, true)

		job := newJob(&longhornclient.RancherClient{
			Volume: &volumeOperationsRebuilding{t: t, volumes: clientVols, replicaRebuilding: true},
		}, objs...)

		err := StartVolumeJobs(job, recurringJob)
		assert.NoError(t, err, "a rebuild-related skip must not fail the sweep")

		rj, getErr := job.lhClient.LonghornV1beta2().RecurringJobs(namespace).
			Get(context.Background(), jobName, metav1.GetOptions{})
		if assert.NoError(t, getErr, "no error expected when getting a recurring job") {
			cond := types.GetCondition(rj.Status.Conditions, longhorn.RecurringJobConditionTypeVolumesSkipped)
			assert.Equal(t, longhorn.ConditionStatusTrue, cond.Status)
			assert.Contains(t, cond.Message, "3 volume(s)")
			assert.Contains(t, cond.Message, "vol-a, vol-b, vol-c")
		}
	})

	t.Run("update Condition[VolumesSkipped] to false if no volume was skipped in current run", func(t *testing.T) {
		names := []string{"vol-c", "vol-a", "vol-b"}

		rjVolumesSkippedTrue := &longhorn.RecurringJob{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName,
				Namespace: namespace,
			},
			Spec: longhorn.RecurringJobSpec{Concurrency: 1},
			Status: longhorn.RecurringJobStatus{
				Conditions: []longhorn.Condition{
					{
						Type:   longhorn.RecurringJobConditionTypeVolumesSkipped,
						Status: longhorn.ConditionStatusTrue,
						Reason: longhorn.RecurringJobConditionReasonReplicaRebuilding,
					},
				},
			},
		}

		objs, clientVols := seedVolumesForJob(names, rjVolumesSkippedTrue, false)

		job := newJob(&longhornclient.RancherClient{
			Volume: &volumeOperationsRebuilding{t: t, volumes: clientVols, replicaRebuilding: false},
		}, objs...)

		err := StartVolumeJobs(job, rjVolumesSkippedTrue)
		assert.NoError(t, err, "a rebuild-related skip must not fail the sweep")

		rj, getErr := job.lhClient.LonghornV1beta2().RecurringJobs(namespace).
			Get(context.Background(), jobName, metav1.GetOptions{})
		if assert.NoError(t, getErr, "no error expected when getting a recurring job") {
			cond := types.GetCondition(rj.Status.Conditions, longhorn.RecurringJobConditionTypeVolumesSkipped)
			assert.Equal(t, longhorn.ConditionStatusFalse, cond.Status,
				"expected recurring job status to be 'False' as no volume was skipped during this run")
		}
	})
}

func seedVolumesForJob(names []string, recurringJob *longhorn.RecurringJob, rebuilding bool) ([]runtime.Object, map[string]*longhornclient.Volume) {
	objs := []runtime.Object{newSetting(), recurringJob.DeepCopy()}
	clientVols := map[string]*longhornclient.Volume{}
	for _, n := range names {
		objs = append(objs, &longhorn.Volume{
			ObjectMeta: metav1.ObjectMeta{
				Name:      n,
				Namespace: namespace,
				Labels:    types.GetRecurringJobLabelValueMap(types.LonghornLabelRecurringJob, jobName),
			},
			Status: longhorn.VolumeStatus{
				State:      longhorn.VolumeStateAttached,
				Robustness: longhorn.VolumeRobustnessDegraded,
			},
		})
		clientVols[n] = &longhornclient.Volume{
			Name:          n,
			State:         string(longhorn.VolumeStateAttached),
			RebuildStatus: []longhornclient.RebuildStatus{{IsRebuilding: rebuilding}},
		}
	}
	return objs, clientVols
}

// stateVolumeOperations serves a volume in a fixed state and records the
// engine-only actions. Like the real API, those actions fail unless the volume
// is attached.
type stateVolumeOperations struct {
	longhornclient.VolumeOperations
	state   longhorn.VolumeState
	actions []string
}

var errTestEngineAction = errors.New("engine action reached")

func (o *stateVolumeOperations) ById(name string) (*longhornclient.Volume, error) {
	return &longhornclient.Volume{Name: name, State: string(o.state)}, nil
}

func (o *stateVolumeOperations) ActionSnapshotCRList(*longhornclient.Volume) (*longhornclient.SnapshotCRListOutput, error) {
	o.actions = append(o.actions, "snapshotCRList")
	return &longhornclient.SnapshotCRListOutput{}, nil
}

func (o *stateVolumeOperations) engineAction(action string) error {
	o.actions = append(o.actions, action)
	if o.state != longhorn.VolumeStateAttached {
		return errors.New("Action [" + action + "] not available")
	}
	// Stop here so the test does not wait for the purge status poll.
	return errTestEngineAction
}

func (o *stateVolumeOperations) ActionSnapshotPurge(*longhornclient.Volume) (*longhornclient.Volume, error) {
	return &longhornclient.Volume{}, o.engineAction("snapshotPurge")
}

func (o *stateVolumeOperations) ActionTrimFilesystem(*longhornclient.Volume) (*longhornclient.Volume, error) {
	return &longhornclient.Volume{}, o.engineAction("trimFilesystem")
}

// TestVolumeJobRunSkipsDetachedVolumeForEngineTasks covers longhorn/longhorn#14700:
// with allow-recurring-job-while-volume-detached enabled, a detached volume must
// not fail snapshot-cleanup or filesystem-trim.
func TestVolumeJobRunSkipsDetachedVolumeForEngineTasks(t *testing.T) {
	tests := []struct {
		name        string
		task        longhorn.RecurringJobType
		state       longhorn.VolumeState
		wantErr     error
		wantActions []string
	}{
		{
			name:  "snapshot-cleanup skips detached volume",
			task:  longhorn.RecurringJobTypeSnapshotCleanup,
			state: longhorn.VolumeStateDetached,
		},
		{
			name:  "filesystem-trim skips detached volume",
			task:  longhorn.RecurringJobTypeFilesystemTrim,
			state: longhorn.VolumeStateDetached,
		},
		{
			name:  "filesystem-trim skips detaching volume",
			task:  longhorn.RecurringJobTypeFilesystemTrim,
			state: longhorn.VolumeStateDetaching,
		},
		{
			name:        "snapshot-cleanup purges attached volume",
			task:        longhorn.RecurringJobTypeSnapshotCleanup,
			state:       longhorn.VolumeStateAttached,
			wantErr:     errTestEngineAction,
			wantActions: []string{"snapshotCRList", "snapshotPurge"},
		},
		{
			name:        "filesystem-trim trims attached volume",
			task:        longhorn.RecurringJobTypeFilesystemTrim,
			state:       longhorn.VolumeStateAttached,
			wantErr:     errTestEngineAction,
			wantActions: []string{"trimFilesystem"},
		},
		{
			name:        "snapshot-delete still runs on detached volume",
			task:        longhorn.RecurringJobTypeSnapshotDelete,
			state:       longhorn.VolumeStateDetached,
			wantActions: []string{"snapshotCRList"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := logrus.New()
			logger.SetOutput(io.Discard)
			operations := &stateVolumeOperations{state: tt.state}
			job := &VolumeJob{
				Job: &Job{
					api:             &longhornclient.RancherClient{Volume: operations},
					lhClient:        lhfake.NewSimpleClientset(), // nolint: staticcheck
					eventRecorder:   record.NewFakeRecorder(10),
					logger:          logger,
					name:            testVolumeJob,
					namespace:       "longhorn-system",
					retentionPolicy: longhorn.RecurringJobRetentionPolicyCountBased,
					task:            tt.task,
				},
				logger:     logger.WithField("volume", "test-volume"),
				volumeName: "test-volume",
				specLabels: map[string]string{types.RecurringJobLabel: testVolumeJob},
			}

			err := job.run()

			if tt.wantErr != nil {
				assert.ErrorIs(t, err, tt.wantErr)
			} else {
				assert.NoError(t, err)
			}
			assert.Equal(t, tt.wantActions, operations.actions)
		})
	}
}
