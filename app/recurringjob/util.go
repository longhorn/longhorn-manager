package recurringjob

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	"k8s.io/client-go/rest"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhornclient "github.com/longhorn/longhorn-manager/client"
	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhclientset "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned"
)

func filterSnapshotCRs(snapshotCRs []longhornclient.SnapshotCR, predicate func(snapshot longhornclient.SnapshotCR) bool) []longhornclient.SnapshotCR {
	filtered := []longhornclient.SnapshotCR{}
	for _, snapshotCR := range snapshotCRs {
		if predicate(snapshotCR) {
			filtered = append(filtered, snapshotCR)
		}
	}
	return filtered
}

// filterSnapshotCRsWithLabel return snapshotCRs that have LabelKey and LabelValue
func filterSnapshotCRsWithLabel(snapshotCRs []longhornclient.SnapshotCR, labelKey, labelValue string) []longhornclient.SnapshotCR {
	return filterSnapshotCRs(snapshotCRs, func(snapshotCR longhornclient.SnapshotCR) bool {
		snapshotLabelValue, found := snapshotCR.Labels[labelKey]
		return found && labelValue == snapshotLabelValue
	})
}

// filterSnapshotCRsNotInTargets returns snapshots that are not in the Targets
func filterSnapshotCRsNotInTargets(snapshotCRs []longhornclient.SnapshotCR, targets map[string]struct{}) []longhornclient.SnapshotCR {
	return filterSnapshotCRs(snapshotCRs, func(snapshotCR longhornclient.SnapshotCR) bool {
		if _, ok := targets[snapshotCR.Name]; !ok {
			return true
		}
		return false
	})
}

// filterExpiredItems returns the names of items to clean up. The two retention
// policies work independently and exactly one is in force:
//
//   - age-based expires an item that has existed for longer than retainAge as of
//     now, a rolling window re-evaluated on every run. retainCount is not read.
//   - count-based expires an item that is not among the newest retainCount items.
//     retainAge is not read. New jobs default to count-based and jobs predating the
//     policy field are backfilled to it on upgrade.
//
// A non-positive retainAge expires nothing under age-based. Treating it as "the
// window is already past" would delete every snapshot/backup on the next run, so
// the safe reading is that the job is not configured yet; the webhook rejects the
// combination up front.
//
// A retainCount of 0 under count-based expires everything, which is not a
// misconfiguration: the webhook allows retain 0 for the snapshot-cleanup,
// snapshot-delete and filesystem-trim tasks precisely so a snapshot-delete job can
// clear every snapshot.
func filterExpiredItems(nts []NameWithTimestamp, retainCount int, retainAge time.Duration, policy longhorn.RecurringJobRetentionPolicy, now time.Time) []string {
	sort.Slice(nts, func(i, j int) bool {
		return nts[i].Timestamp.Before(nts[j].Timestamp)
	})

	// Items with index < countExpiredBoundary are beyond the newest retainCount.
	countExpiredBoundary := len(nts)
	if retainCount >= 0 {
		countExpiredBoundary = len(nts) - retainCount
	}

	ret := []string{}
	for i, nt := range nts {
		expired := false

		switch policy {
		case longhorn.RecurringJobRetentionPolicyAgeBased:
			expired = retainAge > 0 && now.Sub(nt.Timestamp) > retainAge
		case longhorn.RecurringJobRetentionPolicyCountBased:
			// nts is sorted from oldest to newest, so the first len(nts) - retainCount items are expired.
			expired = i < countExpiredBoundary
		default:
			// Unreachable: new jobs default to count-based, existing jobs are backfilled on
			// upgrade, and the webhook rejects an empty or unrecognized policy. Returning
			// nothing is the safe fail-mode so an unexpected policy never deletes anything.
			return ret
		}

		if expired {
			ret = append(ret, nt.Name)
		}
	}
	return ret
}

func snapshotCRsToNameWithTimestamps(snapshotCRs []longhornclient.SnapshotCR) []NameWithTimestamp {
	result := make([]NameWithTimestamp, 0, len(snapshotCRs))
	for _, snapshotCR := range snapshotCRs {
		t, err := time.Parse(time.RFC3339, snapshotCR.CrCreationTime)
		if err != nil {
			logrus.Errorf("Failed to parse datetime %v for snapshot CR %v",
				snapshotCR.CrCreationTime, snapshotCR.Name)
			continue
		}
		result = append(result, NameWithTimestamp{
			Name:      snapshotCR.Name,
			Timestamp: t,
		})
	}
	return result
}

func snapshotCRsToNames(snapshotCRs []longhornclient.SnapshotCR) []string {
	result := []string{}
	for _, snapshotCR := range snapshotCRs {
		result = append(result, snapshotCR.Name)
	}
	return result
}

// filterVolumesForJob appends the names of eligible volumes not already in filterNames.
func filterVolumesForJob(allowDetached bool, volumes []longhorn.Volume, filterNames *[]string) {
	for _, volume := range volumes {
		// skip duplicates
		if util.Contains(*filterNames, volume.Name) {
			continue
		}

		if isVolumeEligibleForJob(allowDetached, &volume) {
			*filterNames = append(*filterNames, volume.Name)
		}
	}
}

// isVolumeEligibleForJob reports whether a recurring job can run on the volume: it must
// not be restoring from a backup, a local data engine volume, on standby or faulted,
// and must be attached unless allowDetached is set. It logs the reason when the volume is skipped.
func isVolumeEligibleForJob(allowDetached bool, volume *longhorn.Volume) bool {
	logger := logrus.StandardLogger()

	if volume.Status.RestoreRequired {
		logger.Infof("Bypassed to create job for %v volume during restoring from the backup", volume.Name)
		return false
	}

	// The local data engine does not support snapshots, backups, or
	// filesystem trim yet; the webhooks and the volume manager reject
	// them.
	if types.IsDataEngineLocal(volume.Spec.DataEngine) {
		logger.Infof("Skip job for local data engine volume %v", volume.Name)
		return false
	}

	if volume.Status.Robustness != longhorn.VolumeRobustnessFaulted &&
		(volume.Status.State == longhorn.VolumeStateAttached || allowDetached) {
		return true
	}
	logger.Warnf("Cannot create job for %v volume in state %v", volume.Name, volume.Status.State)
	return false
}

func getVolumesBySelector(recurringJobType, recurringJobName, namespace string, client lhclientset.Interface) ([]longhorn.Volume, error) {
	logger := logrus.StandardLogger()

	label := fmt.Sprintf("%s=%s",
		types.GetRecurringJobLabelKey(recurringJobType, recurringJobName), types.LonghornLabelValueEnabled)
	logger.Infof("Got volumes from label %v", label)

	volumes, err := client.LonghornV1beta2().Volumes(namespace).List(context.TODO(), metav1.ListOptions{
		LabelSelector: label,
	})
	if err != nil {
		return nil, err
	}
	return volumes.Items, nil
}

func getSettingAsBoolean(name types.SettingName, namespace string, client lhclientset.Interface) (bool, error) {
	obj, err := client.LonghornV1beta2().Settings(namespace).Get(context.TODO(), string(name), metav1.GetOptions{})
	if err != nil {
		return false, err
	}
	value, err := strconv.ParseBool(obj.Value)
	if err != nil {
		return false, err
	}
	return value, nil
}

func GetLonghornClientset() (*lhclientset.Clientset, error) {
	config, err := rest.InClusterConfig()
	if err != nil {
		return nil, errors.Wrap(err, "failed to get client config")
	}
	return lhclientset.NewForConfig(config)
}

func sliceStringSafely(s string, begin, end int) string {
	if begin < 0 {
		begin = 0
	}
	if end > len(s) {
		end = len(s)
	}
	return s[begin:end]
}

// systemBackupsToNameWithTimestamps maps SystemBackups to NameWithTimestamp by
// Status.CreatedAt for retention sorting. Callers must pre-filter to the states
// eligible for retention (see (*SystemBackupJob).cleanup). Status.CreatedAt is
// only written on the successful upload path, so SystemBackups in Error state
// carry a zero timestamp; that zero intentionally sorts ahead of successful
// (Ready) backups in filterExpiredItems, so failed backups are pruned before
// successful ones (longhorn/longhorn#13203).
func systemBackupsToNameWithTimestamps(systemBackups []longhorn.SystemBackup) []NameWithTimestamp {
	result := make([]NameWithTimestamp, 0, len(systemBackups))
	for _, systemBackup := range systemBackups {
		result = append(result, NameWithTimestamp{
			Name:      systemBackup.Name,
			Timestamp: systemBackup.Status.CreatedAt.Time,
		})
	}
	return result
}

// activeSnapshotBackups returns a map of snapshot names to backup names
// for backups that are still in progress and reference a snapshot.
func activeSnapshotBackups(backups []longhorn.Backup) map[string]string {
	result := map[string]string{}
	for _, backup := range backups {
		if isBackupSnapshotCleanupSafe(backup.Status.State) || backup.Spec.SnapshotName == "" {
			continue
		}
		result[backup.Spec.SnapshotName] = backup.Name
	}
	return result
}

// isBackupSnapshotCleanupSafe returns whether the backup state allows
// its associated snapshot to be safely cleaned up.
func isBackupSnapshotCleanupSafe(state longhorn.BackupState) bool {
	switch state {
	case longhorn.BackupStateCompleted, longhorn.BackupStateError, longhorn.BackupStateUnknown, longhorn.BackupStateDeleting:
		return true
	default:
		return false
	}
}

// firstActiveBackupMember returns a member snapshot of the group that an in-flight backup still reads.
func firstActiveBackupMember(group longhorn.SnapshotGroup, active map[string]string) (snapshot, backup string, found bool) {
	for _, member := range group.Spec.Members {
		if backup, ok := active[member.SnapshotName]; ok {
			return member.SnapshotName, backup, true
		}
	}
	return "", "", false
}
