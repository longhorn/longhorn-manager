package recurringjob

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/util/wait"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	etypes "github.com/longhorn/longhorn-engine/pkg/types"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	defaultDeadlineSeconds       = 300
	snapshotGroupWaitGracePeriod = 30 * time.Second
)

var (
	// errRunRejected marks a run rejected by validation of the data it read. A retry
	// in the same schedule slot would read the same data and be rejected again.
	errRunRejected          = errors.New("snapshot group run rejected")
	errSnapshotLimitReached = errors.New("member volumes have reached their snapshot limits")
)

// StartSnapshotGroupJob runs one scheduled snapshot-group recurring job.
//   - If this run (runName) already created a group, as on a
//     container restart, it waits for that group and reports its outcome.
//   - If another run's group is still unfinished, it skips this run.
//   - If runName is unknown (CronJob spec predates it), it waits on any unfinished group,
//     since that group may be this run's own.
//
// Otherwise, it creates a SnapshotGroup of the assigned volumes and waits for it.
func StartSnapshotGroupJob(job *Job, recurringJob *longhorn.RecurringJob, runName string) error {
	defer job.FlushEvents()

	sgExists, err := job.ListSnapshotGroup()
	if err != nil {
		job.eventRecorder.Event(recurringJob, corev1.EventTypeWarning,
			constant.EventReasonFailedSnapshotGroup, fmt.Sprintf("Failed to list SnapshotGroups for recurring job: %v", err))
		return fmt.Errorf("failed to list SnapshotGroups for recurring job %s: %w", recurringJob.Name, err)
	}

	if sgName, found := findRunGroup(sgExists.Items, runName); found {
		return resumeSnapshotGroup(job, recurringJob, sgName)
	}

	if pendingName, ok := anyInProgress(sgExists.Items); ok {
		if runName == "" {
			// CronJob spec predates the run identity: the group may be this run's own.
			job.logger.Infof(
				"%v is not set, so SnapshotGroup %v may belong to this run; waiting for it",
				types.EnvRecurringJobRunName, pendingName,
			)
			return resumeSnapshotGroup(job, recurringJob, pendingName)
		}
		job.logger.Infof("Skipping this run: SnapshotGroup %v of a previous run is still in progress", pendingName)
		job.eventRecorder.Event(recurringJob, corev1.EventTypeNormal, constant.EventReasonSkippedSnapshotGroup,
			fmt.Sprintf("previous group %s is still InProgress; skipping this run", pendingName))
		return nil
	}

	snapshotGroupJob, err := newSnapshotGroupJob(job, recurringJob, runName)
	if err != nil {
		job.logger.WithError(err).Errorf("Failed to initialize snapshotGroup job")
		job.eventRecorder.Event(recurringJob, corev1.EventTypeWarning,
			constant.EventReasonFailedSnapshotGroup, err.Error())

		switch {
		case errors.Is(err, errSnapshotLimitReached):
			// Retention normally runs after a group is created. A volume at its limit may be
			// full of this job's own expired groups, so run it here too; otherwise every later
			// run is rejected the same way. It deletes only groups beyond retainCount, e.g. with
			// retainCount 2 and SnapshotMaxCount 3:
			// - 2 groups of this job + 1 other snapshot: nothing is expired, so nothing is
			// deleted; the volume stays full until the user frees a snapshot.
			// - 3 groups of this job (one kept earlier for an active backup that has since
			// finished): the oldest is deleted, and the next run has room once its member
			// snapshots are marked removed.
			retentionJob := &SnapshotGroupJob{Job: job, logger: logrus.NewEntry(job.logger).WithField("job", job.name)}
			retentionJob.cleanup("")
			return nil

		case errors.Is(err, errRunRejected):
			// The event is already recorded; the outcome cannot change in this slot.
			return nil

		default:
			return err
		}
	}

	sg, err := snapshotGroupJob.run()
	return snapshotGroupJob.finish(recurringJob, sg, err)
}

// findRunGroup returns this run's own group in any phase, so a retry of the same
// Kubernetes Job reports that group's outcome instead of skipping or creating another.
func findRunGroup(groups []longhorn.SnapshotGroup, runName string) (string, bool) {
	if runName == "" {
		return "", false
	}
	for _, group := range groups {
		if group.DeletionTimestamp == nil && group.Labels[types.GetRecurringJobRunNameLabelKey()] == runName {
			return group.Name, true
		}
	}
	return "", false
}

// anyInProgress reports a group that is created but not yet finished: an empty phase
// (not yet reconciled by the controller) or InProgress. Only Ready and Failed are terminal.
func anyInProgress(groups []longhorn.SnapshotGroup) (string, bool) {
	for _, group := range groups {
		if group.DeletionTimestamp != nil {
			continue
		}
		if group.Status.Phase == longhorn.SnapshotGroupPhaseInProgress || group.Status.Phase == "" {
			return group.Name, true
		}
	}
	return "", false
}

// resumeSnapshotGroup waits for an existing group if needed and reports its outcome.
func resumeSnapshotGroup(job *Job, recurringJob *longhorn.RecurringJob, name string) error {
	resumeJob := &SnapshotGroupJob{
		Job:             job,
		logger:          job.logger.WithFields(logrus.Fields{"job": job.name, "snapshotGroup": name}),
		snapshotGroup:   name,
		deadlineSeconds: defaultDeadlineSeconds,
	}
	resumeJob.logger.Infof("Resuming SnapshotGroup %v", name)
	sg, err := resumeJob.waitForTerminalPhase()
	return resumeJob.finish(recurringJob, sg, err)
}

// newSnapshotGroupJob resolves the volumes assigned to the recurring job and builds the job.
func newSnapshotGroupJob(job *Job, recurringJob *longhorn.RecurringJob, runName string) (*SnapshotGroupJob, error) {
	allowDetached, err := getSettingAsBoolean(types.SettingNameAllowRecurringJobWhileVolumeDetached, job.namespace, job.lhClient)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to get %v setting", types.SettingNameAllowRecurringJobWhileVolumeDetached)
	}

	volumes, ineligibleVols, err := resolveSnapshotGroupVolumes(job, recurringJob, allowDetached)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve volumes assigned to recurring job %v: %w", job.name, err)
	}
	// A snapshot group is meant to be a consistent set. If any assigned volume is left out by
	// filterVolumesForJob (restoring, faulted, or detached while that is not allowed), skip the
	// run instead of creating a smaller group that would still report Ready.
	if len(ineligibleVols) != 0 {
		return nil,
			fmt.Errorf("%w: volumes %q of recurring job %v cannot join a snapshot group: faulted, restoring from backup, legacy linked clone, or detached while that is not allowed",
				errRunRejected, ineligibleVols, job.name)
	}
	if len(volumes) == 0 || len(volumes) > types.SnapshotGroupMaxMemberCount {
		return nil,
			fmt.Errorf("%w: recurring job %v resolves to %d volumes, but a snapshot group must contain between 1 and %d volumes",
				errRunRejected, job.name, len(volumes), types.SnapshotGroupMaxMemberCount)
	}

	// Under count-based retention, a member volume must be able to hold retainCount
	// snapshots plus the new one. If retainCount >= its SnapshotMaxCount, every run's
	// SnapshotGroup fails on that volume and is only cleaned up, so no group ever
	// succeeds. Reject the job up front instead.
	countBasedRetention := job.retentionPolicy == longhorn.RecurringJobRetentionPolicyCountBased
	volumeNames := make([]string, 0, len(volumes))
	var invalidVolumes []string
	for _, volume := range volumes {
		volumeNames = append(volumeNames, volume.Name)
		if countBasedRetention && job.retainCount >= volume.Spec.SnapshotMaxCount {
			invalidVolumes = append(invalidVolumes, fmt.Sprintf("%v(snapshotMaxCount=%d)", volume.Name, volume.Spec.SnapshotMaxCount))
		}
	}

	if len(invalidVolumes) > 0 {
		err := fmt.Errorf("%w: invalid retainCount: retainCount %d of recurring job %v must be less than SnapshotMaxCount of every member volume: %v",
			errRunRejected, job.retainCount, job.name, strings.Join(invalidVolumes, ", "))
		return nil, err
	}

	if err := checkSnapshotLimits(job, volumes, volumeNames); err != nil {
		return nil, err
	}

	snapshotGroupName := sliceStringSafely(types.GetCronJobNameForRecurringJob(job.name), 0, 8) + "-" + util.UUID()

	logger := job.logger.WithFields(logrus.Fields{
		// job-specific fields
		"job":            job.name,
		"task":           job.task,
		"retainCount":    job.retainCount,
		"parameters":     job.parameters,
		"executionCount": job.executionCount,
		// snapshotGroup-specific fields
		"snapshotGroup": snapshotGroupName,
		"volumes":       volumeNames,
	})

	newJob := &SnapshotGroupJob{
		Job:             job,
		logger:          logger,
		snapshotGroup:   snapshotGroupName,
		runName:         runName,
		volumes:         volumeNames,
		labels:          recurringJob.Spec.Labels,
		deadlineSeconds: defaultDeadlineSeconds,
	}

	return newJob, nil
}

// resolveSnapshotGroupVolumes returns the volumes assigned to the recurring job, either
// directly through the job label or through one of its groups, that are eligible to
// join a snapshot group, sorted by name. It also returns how many assigned volumes
// were ineligible, so the caller can skip the run rather than create a partial group.
//
// The selectors mirror the ones in startVolumeJobs; keep the two in sync.
func resolveSnapshotGroupVolumes(job *Job, recurringJob *longhorn.RecurringJob, allowDetached bool) ([]*longhorn.Volume, []string, error) {
	var assignedVols []*longhorn.Volume
	collectAssigned := func(vols []longhorn.Volume) {
		for i := range vols {
			assignedVols = append(assignedVols, &vols[i])
		}
	}

	volumes, err := getVolumesBySelector(types.LonghornLabelRecurringJob, job.name, job.namespace, job.lhClient)
	if err != nil {
		return nil, nil, err
	}
	collectAssigned(volumes)

	for _, jobGroup := range recurringJob.Spec.Groups {
		volumes, err := getVolumesBySelector(types.LonghornLabelRecurringJobGroup, jobGroup, job.namespace, job.lhClient)
		if err != nil {
			return nil, nil, err
		}
		collectAssigned(volumes)
	}

	// A volume can match both the job label and a group label. Sort by name (stable, so
	// the first-listed copy is kept) and drop adjacent duplicates. Filtering below keeps
	// the order, so the result is already sorted.
	slices.SortStableFunc(assignedVols, func(a, b *longhorn.Volume) int { return strings.Compare(a.Name, b.Name) })
	assignedVols = slices.CompactFunc(assignedVols, func(a, b *longhorn.Volume) bool { return a.Name == b.Name })

	var filteredVols []*longhorn.Volume
	var ineligibleVols []string
	for _, volume := range assignedVols {
		if types.IsLegacyLinkedCloneVolume(volume) || !isVolumeEligibleForJob(allowDetached, volume) {
			ineligibleVols = append(ineligibleVols, volume.Name)
			continue
		}
		filteredVols = append(filteredVols, volume)
	}

	return filteredVols, ineligibleVols, nil
}

// checkSnapshotLimits returns an error naming the member volumes that have already reached
// SnapshotMaxCount or SnapshotMaxSize, because the engine would refuse their member snapshot
// and fail the whole group.
func checkSnapshotLimits(job *Job, volumes []*longhorn.Volume, volumeNames []string) error {
	requirement, err := labels.NewRequirement(types.LonghornLabelVolume, selection.In, volumeNames)
	if err != nil {
		return errors.Wrapf(err, "failed to build the engine selector for recurring job %v", job.name)
	}
	engineList, err := job.lhClient.LonghornV1beta2().Engines(job.namespace).List(context.TODO(), metav1.ListOptions{
		LabelSelector: labels.NewSelector().Add(*requirement).String(),
	})
	if err != nil {
		return errors.Wrapf(err, "failed to list engines of member volumes for recurring job %v", job.name)
	}

	type snapshotUsage struct {
		count int
		size  int64
	}
	usageByVolume := make(map[string]snapshotUsage, len(volumes))
	for _, engine := range engineList.Items {
		var usage snapshotUsage
		for _, snapshot := range engine.Status.Snapshots {
			if snapshot == nil || snapshot.Name == etypes.VolumeHeadName || snapshot.Removed {
				continue
			}
			usage.count++
			if snapshot.Size == "" {
				continue
			}
			size, err := strconv.ParseInt(snapshot.Size, 10, 64)
			if err != nil {
				return errors.Wrapf(err, "failed to parse size %q of snapshot %v of volume %v", snapshot.Size, snapshot.Name, engine.Spec.VolumeName)
			}
			usage.size += size
		}
		// A volume has two engines during a live migration; keep the larger usage.
		current := usageByVolume[engine.Spec.VolumeName]
		usageByVolume[engine.Spec.VolumeName] = snapshotUsage{count: max(current.count, usage.count), size: max(current.size, usage.size)}
	}

	var limitReached []string
	for _, volume := range volumes {
		usage := usageByVolume[volume.Name]
		switch {
		case volume.Spec.SnapshotMaxCount > 0 && usage.count >= volume.Spec.SnapshotMaxCount:
			limitReached = append(limitReached, fmt.Sprintf("%v (%d/%d snapshots)", volume.Name, usage.count, volume.Spec.SnapshotMaxCount))
		case volume.Spec.SnapshotMaxSize > 0 && usage.size >= volume.Spec.SnapshotMaxSize:
			limitReached = append(limitReached, fmt.Sprintf("%v (%d/%d bytes of snapshots)", volume.Name, usage.size, volume.Spec.SnapshotMaxSize))
		}
	}
	if len(limitReached) > 0 {
		return fmt.Errorf("cannot create snapshot group for recurring job %v: %w: %v; delete snapshots or raise the limits",
			job.name, errSnapshotLimitReached, strings.Join(limitReached, ", "))
	}
	return nil
}

// run creates the SnapshotGroup with the resolved volumes as explicit members,
// tags it with the owning job's label, and waits for it to reach a terminal phase.
func (job *SnapshotGroupJob) run() (*longhorn.SnapshotGroup, error) {
	job.logger.Info("Starting SnapshotGroup job")

	sgLabels := map[string]string{
		types.GetRecurringJobLabelKey(types.LonghornLabelRecurringJob, string(longhorn.RecurringJobTypeSnapshotGroup)): job.name,
	}
	if job.runName != "" {
		sgLabels[types.GetRecurringJobRunNameLabelKey()] = job.runName
	}

	newSnapshotGroup := &longhorn.SnapshotGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      job.snapshotGroup,
			Namespace: job.namespace,
			Labels:    sgLabels,
		},
		Spec: longhorn.SnapshotGroupSpec{
			Volumes:         job.volumes,
			Labels:          job.labels,
			DeadlineSeconds: job.deadlineSeconds,
		},
	}

	_, err := job.CreateSnapshotGroup(newSnapshotGroup)
	if err != nil {
		job.logger.WithError(err).Error("Failed to run snapshotGroup job")
		if apierrors.IsInvalid(err) || apierrors.IsBadRequest(err) {
			// Admission rejected this spec; a retry in the same slot sends the same spec.
			return nil, fmt.Errorf("%w: failed to create SnapshotGroup: %w", errRunRejected, err)
		}
		return nil, fmt.Errorf("failed to create SnapshotGroup: %w", err)
	}
	job.logger.Infof("Created SnapshotGroup %v, waiting for it to finish", job.snapshotGroup)

	return job.waitForTerminalPhase()
}

// waitForTerminalPhase polls the group until it is Ready or Failed. The timeout
// (deadline plus grace period) is only a backstop: the controller itself fails the
// group once its deadline passes.
func (job *SnapshotGroupJob) waitForTerminalPhase() (*longhorn.SnapshotGroup, error) {
	// the controller fails the group after deadlineSeconds
	// the extra margin is a backstop in case the controller itself is not running
	timeout := time.Duration(job.deadlineSeconds)*time.Second + snapshotGroupWaitGracePeriod
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var final *longhorn.SnapshotGroup
	var lastGetErr error
	err := wait.PollUntilContextCancel(ctx, WaitInterval, true, func(ctx context.Context) (bool, error) {
		sg, err := job.GetSnapshotGroup(ctx, job.snapshotGroup)
		if err != nil {
			if apierrors.IsNotFound(err) {
				// polling cannot recover a deleted group; fail so the Job retries and creates a new one
				return false, fmt.Errorf("failed to get SnapshotGroup: %w", err)
			}
			lastGetErr = err
			job.logger.WithError(err).Warn("Transient error getting SnapshotGroup, will retry")
			return false, nil
		}
		lastGetErr = nil
		final = sg

		switch sg.Status.Phase {
		case longhorn.SnapshotGroupPhaseReady, longhorn.SnapshotGroupPhaseFailed:
			return true, nil
		}
		job.logger.Debugf("SnapshotGroup %v is in phase %q, waiting", sg.Name, sg.Status.Phase)
		return false, nil
	})
	if err != nil {
		if lastGetErr != nil {
			err = fmt.Errorf("%w (last GET error: %v)", err, lastGetErr)
		}
		return final, fmt.Errorf("failed waiting for SnapshotGroup %v to finish: %w", job.snapshotGroup, err)
	}
	return final, nil
}

// finish reports the run's outcome, then applies retention. When the result is an
// error, the Job retries with the same run name and resumes this run's group. That
// group is normally still InProgress, so retention ignores it anyway. It is excluded
// explicitly in case it turned terminal between the wait timing out and the cleanup
// listing groups.
func (job *SnapshotGroupJob) finish(recurringJob *longhorn.RecurringJob, sg *longhorn.SnapshotGroup, err error) error {
	result := job.recordResult(recurringJob, sg, err)
	keep := ""
	if result != nil {
		keep = job.snapshotGroup
	}
	job.cleanup(keep)
	return result
}

// cleanup removes expired SnapshotGroups based on the configured retention policy.
// Only Ready and Failed SnapshotGroups are considered for retention;
// Groups containing snapshots used by active backups are skipped.
func (job *SnapshotGroupJob) cleanup(keep string) {
	job.logger.Info("Cleaning up expired snapshot groups")
	defer job.logger.Info("Finished cleaning up expired snapshot groups")

	snapshotGroupList, err := job.ListSnapshotGroup()
	if err != nil {
		job.logger.WithError(err).Warn("Failed to list snapshot groups")
		return
	}

	// InProgress are never counted or deleted.
	eligible := make([]longhorn.SnapshotGroup, 0, len(snapshotGroupList.Items))
	for _, snapshotGroup := range snapshotGroupList.Items {
		if snapshotGroup.Name == keep {
			continue
		}
		if snapshotGroup.DeletionTimestamp == nil && isSnapshotGroupEligibleForRetention(snapshotGroup.Status.Phase) {
			eligible = append(eligible, snapshotGroup)
		}
	}

	toDelete := filterExpiredSnapshotGroupItems(eligible, job.retainCount, job.retainAge, job.retentionPolicy, time.Now())

	if len(toDelete) == 0 {
		return
	}

	backupList, err := job.lhClient.LonghornV1beta2().Backups(job.namespace).List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		job.logger.WithError(err).Warn("Failed to list backups, skipping snapshot group cleanup")
		return
	}
	snapshotBackupMap := activeSnapshotBackups(backupList.Items)

	for _, snapshotGroup := range toDelete {
		name := snapshotGroup.Name
		if snapshot, backup, anyActive := firstActiveBackupMember(snapshotGroup, snapshotBackupMap); anyActive {
			job.logger.Debugf("Deferred deleting snapshot group %v: member snapshot %v is used by active backup %v",
				name, snapshot, backup)
			continue
		}

		job.logger.Infof("Deleting snapshot group %v", name)
		err = job.DeleteSnapshotGroup(name)
		if err != nil && !apierrors.IsNotFound(err) {
			job.logger.WithError(err).Warnf("Failed to delete snapshot group %v", name)
		}
	}
}

// isSnapshotGroupEligibleForRetention reports whether a SnapshotGroup should be
// considered by retention cleanup. Only the completed terminal states Ready and
// Failed participate.
func isSnapshotGroupEligibleForRetention(phase longhorn.SnapshotGroupPhase) bool {
	return phase == longhorn.SnapshotGroupPhaseReady || phase == longhorn.SnapshotGroupPhaseFailed
}

// filterExpiredSnapshotGroupItems returns the snapshot groups that
// retention says to delete. groups must be limited to one job's Ready/Failed
// groups.
//   - Count-based: keeps at most retainCount groups. Failed groups are deleted
//     before Ready ones, oldest first within each phase, so a Ready group is
//     deleted only once no Failed group is left. A negative retainCount deletes nothing.
//   - Age-based: deletes every group older than retainAge, regardless of phase.
//     A retainAge <= 0 deletes nothing.
//   - Any other policy deletes nothing.
func filterExpiredSnapshotGroupItems(groups []longhorn.SnapshotGroup, retainCount int, retainAge time.Duration,
	policy longhorn.RecurringJobRetentionPolicy, now time.Time) []longhorn.SnapshotGroup {
	var filtered []longhorn.SnapshotGroup

	switch policy {
	case longhorn.RecurringJobRetentionPolicyCountBased:
		excess := len(groups) - retainCount
		if retainCount < 0 || excess <= 0 {
			return filtered
		}

		// Delete Failed groups first, then Ready groups that are no longer
		// usable (ReadyToUse=false), then healthy Ready groups; oldest first.
		rank := func(group *longhorn.SnapshotGroup) int {
			switch {
			case group.Status.Phase == longhorn.SnapshotGroupPhaseFailed:
				return 0
			case !group.Status.ReadyToUse:
				return 1
			default:
				return 2
			}
		}

		sort.Slice(groups, func(i, j int) bool {
			if ri, rj := rank(&groups[i]), rank(&groups[j]); ri != rj {
				return ri < rj
			}
			if !groups[i].CreationTimestamp.Equal(&groups[j].CreationTimestamp) {
				return groups[i].CreationTimestamp.Before(&groups[j].CreationTimestamp)
			}
			return groups[i].Name < groups[j].Name
		})

		filtered = append(filtered, groups[:excess]...)

	case longhorn.RecurringJobRetentionPolicyAgeBased:
		if retainAge <= 0 {
			return filtered
		}
		for _, group := range groups {
			if now.Sub(group.CreationTimestamp.Time) > retainAge {
				filtered = append(filtered, group)
			}
		}

	default:
		// Unknown policy: delete nothing.
	}

	return filtered
}

// recordResult logs and emits one event for the run's outcome on the RecurringJob.
// It returns an error only when a retry of the Job can change the outcome: waiting
// failed, the group was not observed, or its phase is unexpected. A group that reached
// a terminal phase (Failed, or Ready but not ready to use) is reported with a Warning
// event and returns nil, so the Job is not retried.
func (job *SnapshotGroupJob) recordResult(recurringJob *longhorn.RecurringJob, sg *longhorn.SnapshotGroup, err error) error {
	recordError := func(err error) error {
		job.logger.WithError(err).Error("snapshotGroup job failed")
		job.eventRecorder.Event(recurringJob, corev1.EventTypeWarning,
			constant.EventReasonFailedSnapshotGroup, err.Error())
		return err
	}
	recordTerminated := func(err error) error {
		job.logger.WithError(err).Warn("snapshotGroup is not usable")
		job.eventRecorder.Event(recurringJob, corev1.EventTypeWarning,
			constant.EventReasonFailedSnapshotGroup, err.Error())
		return nil
	}
	recordCompleted := func(msg string) error {
		job.logger.Info(msg)
		job.eventRecorder.Event(recurringJob, corev1.EventTypeNormal,
			constant.EventReasonCompletedSnapshotGroup, msg)
		return nil
	}

	switch {
	case errors.Is(err, errRunRejected):
		return recordTerminated(err)

	case err != nil:
		return recordError(err)

	case sg == nil:
		return recordError(fmt.Errorf("SnapshotGroup %v was not observed for recurring job %v", job.snapshotGroup, job.name))

	case sg.Status.Phase == longhorn.SnapshotGroupPhaseFailed:
		return recordTerminated(fmt.Errorf("SnapshotGroup %s reached %v phase: %s", sg.Name, sg.Status.Phase, sg.Status.Error))

	case sg.Status.Phase == longhorn.SnapshotGroupPhaseReady:
		if !sg.Status.ReadyToUse {
			return recordTerminated(fmt.Errorf("SnapshotGroup %s reached %v phase but not ready to use", sg.Name, sg.Status.Phase))
		}
		return recordCompleted(fmt.Sprintf("SnapshotGroup %s is ready", sg.Name))

	default:
		return recordError(fmt.Errorf("SnapshotGroup %s reached an unexpected phase: %v", sg.Name, sg.Status.Phase))
	}
}
