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

// volumeOperationsDetached serves a detached volume. The purge and trim actions
// are not offered by the API for a detached volume, so calling either one is
// the bug of longhorn/longhorn#14700: it fails the whole recurring job.
type volumeOperationsDetached struct {
	longhornclient.VolumeOperations
	t       *testing.T
	volumes map[string]*longhornclient.Volume
}

func (o *volumeOperationsDetached) ById(id string) (*longhornclient.Volume, error) {
	return o.volumes[id], nil
}

func (o *volumeOperationsDetached) ActionSnapshotCRList(*longhornclient.Volume) (*longhornclient.SnapshotCRListOutput, error) {
	return &longhornclient.SnapshotCRListOutput{}, nil
}

func (o *volumeOperationsDetached) ActionSnapshotPurge(*longhornclient.Volume) (*longhornclient.Volume, error) {
	o.t.Error("ActionSnapshotPurge must not be called for a detached volume")
	return nil, errors.New("Action [snapshotPurge] not available on detached volume")
}

func (o *volumeOperationsDetached) ActionTrimFilesystem(*longhornclient.Volume) (*longhornclient.Volume, error) {
	o.t.Error("ActionTrimFilesystem must not be called for a detached volume")
	return nil, errors.New("Action [trimFilesystem] not available on detached volume")
}

// TestStartVolumeJobsSkipsDetachedVolumes verifies longhorn/longhorn#14700: with
// allow-recurring-job-while-volume-detached=true a detached volume is selected,
// but snapshot-cleanup and filesystem-trim need an attached volume. The volume
// must be skipped without failing the sweep, or the Job pod exits non-zero and
// ends in BackoffLimitExceeded every run.
func TestStartVolumeJobsSkipsDetachedVolumes(t *testing.T) {
	for _, task := range []longhorn.RecurringJobType{
		longhorn.RecurringJobTypeSnapshotCleanup,
		longhorn.RecurringJobTypeFilesystemTrim,
	} {
		t.Run(string(task), func(t *testing.T) {
			setting := newSetting()
			setting.Value = "true"
			volume := &longhorn.Volume{
				ObjectMeta: metav1.ObjectMeta{
					Name:      volumeName,
					Namespace: namespace,
					Labels:    types.GetRecurringJobLabelValueMap(types.LonghornLabelRecurringJob, jobName),
				},
				Status: longhorn.VolumeStatus{
					State:      longhorn.VolumeStateDetached,
					Robustness: longhorn.VolumeRobustnessUnknown,
				},
			}
			recurringJob := &longhorn.RecurringJob{
				ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: namespace},
				Spec:       longhorn.RecurringJobSpec{Concurrency: 1},
			}
			logger := logrus.New()
			logger.SetOutput(io.Discard)
			job := &Job{
				api: &longhornclient.RancherClient{
					Volume: &volumeOperationsDetached{t: t, volumes: map[string]*longhornclient.Volume{
						volumeName: {Name: volumeName, State: string(longhorn.VolumeStateDetached)},
					}},
				},
				lhClient:      lhfake.NewSimpleClientset(setting, volume, recurringJob), // nolint: staticcheck
				logger:        logger,
				eventRecorder: record.NewFakeRecorder(10),
				name:          jobName,
				namespace:     namespace,
				task:          task,
			}

			err := StartVolumeJobs(job, recurringJob)

			assert.NoError(t, err, "a detached volume must be skipped, not fail the sweep")
		})
	}
}

// TestTaskRequiresAttachedVolume pins which job types may not run on a detached
// volume. Snapshot and backup attach the volume themselves through their
// snapshot/backup CRs, so they must keep running.
func TestTaskRequiresAttachedVolume(t *testing.T) {
	needs := map[longhorn.RecurringJobType]bool{
		longhorn.RecurringJobTypeSnapshotCleanup: true,
		longhorn.RecurringJobTypeFilesystemTrim:  true,
	}
	for _, task := range []longhorn.RecurringJobType{
		longhorn.RecurringJobTypeSnapshot,
		longhorn.RecurringJobTypeSnapshotForceCreate,
		longhorn.RecurringJobTypeSnapshotDelete,
		longhorn.RecurringJobTypeSnapshotCleanup,
		longhorn.RecurringJobTypeBackup,
		longhorn.RecurringJobTypeBackupForceCreate,
		longhorn.RecurringJobTypeFilesystemTrim,
	} {
		assert.Equal(t, needs[task], taskRequiresAttachedVolume(task), "task %v", task)
	}
}
