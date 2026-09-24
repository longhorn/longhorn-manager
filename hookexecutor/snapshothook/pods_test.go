package snapshothook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"k8s.io/apimachinery/pkg/types"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

func newRunningPod(name, uid, pvcName string, containerIDs ...string) corev1.Pod {
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "app", UID: types.UID(uid)},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	for _, id := range containerIDs {
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
			ContainerID: id,
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		})
	}
	return pod
}

func TestConsumerPodsUsingPVC(t *testing.T) {
	running := newRunningPod("running", "1", "pvc", "c")
	otherPVC := newRunningPod("other", "2", "other-pvc", "c")
	starting := newRunningPod("starting", "3", "pvc", "c")
	starting.Status.Phase = corev1.PodPending
	scheduled := newRunningPod("scheduled", "6", "pvc")
	scheduled.Status.Phase = corev1.PodPending
	terminating := newRunningPod("terminating", "4", "pvc", "c")
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	terminatingSucceeded := newRunningPod("terminating-succeeded", "5", "pvc", "c")
	terminatingSucceeded.Status.Phase = corev1.PodSucceeded
	terminatingSucceeded.DeletionTimestamp = &now
	succeeded := newRunningPod("succeeded", "7", "pvc", "c")
	succeeded.Status.Phase = corev1.PodSucceeded
	failedNeverRan := newRunningPod("failed-never-ran", "8", "pvc")
	failedNeverRan.Status.Phase = corev1.PodFailed
	pods := []corev1.Pod{running, otherPVC, starting, scheduled, terminating, terminatingSucceeded, succeeded, failedNeverRan}

	matched := ConsumerPodsUsingPVC(pods, "pvc")
	assert.Len(t, matched, 2)
	assert.Equal(t, "running", matched[0].Name)
	assert.Equal(t, "starting", matched[1].Name)

	shuttingDown := TerminatingPodsUsingPVC(pods, "pvc")
	assert.Len(t, shuttingDown, 1)
	assert.Equal(t, "terminating", shuttingDown[0].Name)

	// Terminal pods that ran a container are returned whether retained or
	// being deleted; one that never started a container wrote nothing.
	finished := TerminalPodsUsingPVC(pods, "pvc")
	assert.Len(t, finished, 2)
	assert.Equal(t, "terminating-succeeded", finished[0].Name)
	assert.Equal(t, "succeeded", finished[1].Name)
}

func TestPodRanSince(t *testing.T) {
	since := time.Date(2026, time.July, 30, 0, 0, 0, 0, time.UTC)
	terminatedAt := func(finishedAt time.Time) corev1.ContainerStatus {
		return corev1.ContainerStatus{State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(finishedAt)},
		}}
	}

	cases := []struct {
		name      string
		createdAt time.Time
		status    corev1.PodStatus
		expected  bool
	}{
		{
			name:      "created after",
			createdAt: since.Add(time.Second),
			expected:  true,
		},
		{
			name:      "created in the same second",
			createdAt: since,
			expected:  true,
		},
		{
			name:      "created before, finished after",
			createdAt: since.Add(-time.Minute),
			status:    corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{terminatedAt(since.Add(time.Second))}},
			expected:  true,
		},
		{
			name:      "created before, finished in the same second",
			createdAt: since.Add(-time.Minute),
			status:    corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{terminatedAt(since)}},
			expected:  true,
		},
		{
			name:      "created before, only the init container finished after",
			createdAt: since.Add(-time.Minute),
			status: corev1.PodStatus{
				InitContainerStatuses: []corev1.ContainerStatus{terminatedAt(since.Add(time.Second))},
				ContainerStatuses:     []corev1.ContainerStatus{{}},
			},
			expected: true,
		},
		{
			name:      "created before, finished before",
			createdAt: since.Add(-time.Minute),
			status:    corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{terminatedAt(since.Add(-time.Second))}},
			expected:  false,
		},
		{
			name:      "created before, no finish time recorded",
			createdAt: since.Add(-time.Minute),
			status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
				{},
				{State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}},
			}},
			expected: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(tc.createdAt)},
				Status:     tc.status,
			}
			assert.Equal(t, tc.expected, PodRanSince(pod, since))
		})
	}
}

func TestPodIdentityChange(t *testing.T) {
	windowStart := time.Date(2026, time.July, 30, 0, 0, 0, 0, time.UTC)
	terminatedAt := func(finishedAt time.Time) *corev1.ContainerStateTerminated {
		return &corev1.ContainerStateTerminated{FinishedAt: metav1.NewTime(finishedAt)}
	}
	recorded := []longhorn.HookPodStatus{
		{Namespace: "app", Name: "p1", UID: "u1", ContainerIDs: []string{"c1", "c2"}},
	}
	same := newRunningPod("p1", "u1", "pvc", "c2", "c1")
	replaced := newRunningPod("p1", "u2", "pvc", "c1", "c2")
	restarted := newRunningPod("p1", "u1", "pvc", "c1", "c3")
	extra := newRunningPod("p2", "u9", "pvc", "c9")
	// A stopped container keeps its ID until the kubelet replaces it.
	stopped := newRunningPod("p1", "u1", "pvc", "c1", "c2")
	stopped.Status.ContainerStatuses[1].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}
	// An init container that finished before the pause was never recorded.
	withFinishedInit := newRunningPod("p1", "u1", "pvc", "c1", "c2")
	withFinishedInit.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		ContainerID: "init",
		State:       corev1.ContainerState{Terminated: terminatedAt(windowStart.Add(-time.Minute))},
	}}
	// A debug container that started and exited inside the hook window is
	// running at neither end.
	withFinishedDebug := newRunningPod("p1", "u1", "pvc", "c1", "c2")
	withFinishedDebug.Status.EphemeralContainerStatuses = []corev1.ContainerStatus{{
		ContainerID: "debug",
		State:       corev1.ContainerState{Terminated: terminatedAt(windowStart.Add(time.Second))},
	}}
	// A crash-looping container that restarted and exited again inside the
	// hook window is waiting at both ends.
	withCrashLoop := newRunningPod("p1", "u1", "pvc", "c1", "c2")
	withCrashLoop.Status.ContainerStatuses = append(withCrashLoop.Status.ContainerStatuses, corev1.ContainerStatus{
		ContainerID:          "crash",
		State:                corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}},
		LastTerminationState: corev1.ContainerState{Terminated: terminatedAt(windowStart)},
	})
	// A recorded container that crashed before the pause and has been
	// running since was paused, so its last termination does not count.
	restartedBeforePause := newRunningPod("p1", "u1", "pvc", "c1", "c2")
	restartedBeforePause.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: terminatedAt(windowStart.Add(time.Second))}

	cases := []struct {
		name     string
		live     []*corev1.Pod
		expected string // substring of the reported change; empty means no change
	}{
		{"identical pods", []*corev1.Pod{&same}, ""},
		{"recorded pod gone", nil, "no longer running"},
		{"pod replaced with new uid", []*corev1.Pod{&replaced}, "was replaced"},
		{"container restarted", []*corev1.Pod{&restarted}, "restarted a container"},
		{"container stopped and kept its ID", []*corev1.Pod{&stopped}, "stopped or restarted a container"},
		{"init container finished before the window", []*corev1.Pod{&withFinishedInit}, ""},
		{"debug container finished during the window", []*corev1.Pod{&withFinishedDebug}, "ran a container that finished during the hook window"},
		{"crash-looping container finished during the window", []*corev1.Pod{&withCrashLoop}, "ran a container that finished during the hook window"},
		{"recorded container restarted before the pause", []*corev1.Pod{&restartedBeforePause}, ""},
		{"new pod appeared", []*corev1.Pod{&same, &extra}, "started during the hook window"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			change := PodIdentityChange(recorded, tc.live, windowStart)
			if tc.expected == "" {
				assert.Empty(t, change)
			} else {
				assert.Contains(t, change, tc.expected)
			}
		})
	}
}
