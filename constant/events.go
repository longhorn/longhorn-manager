package constant

const (
	EventReasonCreate            = "Create"
	EventReasonFailedCreatingFmt = "FailedCreating: %v %v"
	EventReasonCreated           = "Created"
	EventReasonDelete            = "Delete"
	EventReasonDeleting          = "Deleting"
	EventReasonFailedDeleting    = "FailedDeleting"
	EventReasonStart             = "Start"
	EventReasonFailedStarting    = "FailedStarting"
	EventReasonStop              = "Stop"
	EventReasonFailedStopping    = "FailedStopping"
	EventReasonUpdate            = "Update"

	EventReasonRebuilt          = "Rebuilt"
	EventReasonRebuilding       = "Rebuilding"
	EventReasonFailedRebuilding = "FailedRebuilding"

	EventReasonVolumeCloneCompleted                   = "VolumeCloneCompleted"
	EventReasonVolumeCloneCopyCompleteAwaitingHealthy = "VolumeCloneCopyCompleteAwaitingHealthy"
	EventReasonVolumeCloneInitiated                   = "VolumeCloneInitiated"
	EventReasonVolumeCloneFailed                      = "VolumeCloneFailed"

	EventReasonFailedStartingSnapshotPurge = "FailedStartingSnapshotPurge"
	EventReasonTimeoutSnapshotPurge        = "TimeoutSnapshotPurge"
	EventReasonFailedSnapshotPurge         = "FailedSnapshotPurge"
	EventReasonSkippedSnapshotPurge        = "SkippedSnapshotPurge"

	EventReasonCompletedSnapshotGroup = "CompletedSnapshotGroup"
	EventReasonFailedSnapshotGroup    = "FailedSnapshotGroup"
	EventReasonSkippedSnapshotGroup   = "SkippedSnapshotGroup"

	EventReasonRestored      = "Restored"
	EventReasonRestoredFmt   = "Restored %v"
	EventReasonFailedRestore = "FailedRestore"

	EventReasonFailedFilesystemTrim = "FailedFilesystemTrim"

	EventReasonFailedExpansion    = "FailedExpansion"
	EventReasonSucceededExpansion = "SucceededExpansion"
	EventReasonCanceledExpansion  = "CanceledExpansion"

	EventReasonResizing       = "Resizing"
	EventReasonFailedResizing = "FailedResizing"

	EventReasonAttached = "Attached"
	EventReasonDetached = "Detached"
	EventReasonHealthy  = "Healthy"
	EventReasonFaulted  = "Faulted"
	EventReasonDegraded = "Degraded"
	EventReasonOrphaned = "Orphaned"
	EventReasonUnknown  = "Unknown"

	EventReasonEvictionAutomatic     = "EvictionAutomatic"
	EventReasonEvictionUserRequested = "EvictionUserRequested"
	EventReasonEvictionCanceled      = "EvictionCanceled"
	EventReasonEvictionFailed        = "EvictionFailed"
	EventReasonEvictionSkipped       = "EvictionSkipped"

	EventReasonDetachedUnexpectedly = "DetachedUnexpectedly"
	EventReasonWaitForEngineNode    = "WaitForEngineNode"
	EventReasonRemount              = "Remount"
	EventReasonAutoSalvaged         = "AutoSalvaged"

	EventReasonVolumeAntiAffinityNotInherited = "VolumeAntiAffinityNotInherited"
	EventReasonVolumeAntiAffinityMultiplePods = "VolumeAntiAffinityMultiplePods"
	EventReasonReplicaEvictionBlocked         = "ReplicaEvictionBlocked"

	EventReasonFetching = "Fetching"
	EventReasonFetched  = "Fetched"

	EventReasonSyncing = "Syncing"
	EventReasonSynced  = "Synced"

	EventReasonFailedSnapshotDataIntegrityCheck = "FailedSnapshotDataIntegrityCheck"

	EventReasonFailed           = "Failed"
	EventReasonReady            = "Ready"
	EventReasonUploaded         = "Uploaded"
	EventReasonSwitchover       = "Switchover"
	EventReasonFailedSwitchover = "FailedSwitchover"

	EventReasonUpgrade                = "Upgrade"
	EventReasonFailedUpgradePreCheck  = "FailedUpgradePreCheck"
	EventReasonFailedUpgradePostCheck = "FailedUpgradePostCheck"
	EventReasonPassedUpgradeCheck     = "PassedUpgradeCheck"

	EventReasonRolloutSkippedFmt = "RolloutSkipped: %v %v"

	EventReasonMigrationFailed = "MigrationFailed"

	EventReasonOrphanCleanupCompleted = "OrphanCleanupCompleted"

	EventReasonStaleInstance = "StaleInstance"

	EventReasonShardFailed = "ShardFailed"

	// Events the group controller records for snapshot group hooks.
	EventReasonHookDeadlineExceeded       = "HookDeadlineExceeded"
	EventReasonHookDeadlineNearlyExceeded = "HookDeadlineNearlyExceeded"
	EventReasonHookReleaseAbandoned       = "HookReleaseAbandoned"
	EventReasonPreHooksSkipped            = "PreHooksSkipped"

	// Events the hook executor records while running snapshot group hooks.
	EventReasonPreHooksSucceeded  = "PreHooksSucceeded"
	EventReasonPostHooksSucceeded = "PostHooksSucceeded"
	EventReasonPreHookFailed      = "PreHookFailed"
	EventReasonPostHookFailed     = "PostHookFailed"
	EventReasonHookReleaseBlocked = "HookReleaseBlocked"

	// EventReasonHookPolicyBypassed means a snapshot or backup was taken
	// outside a SnapshotGroup on a volume that a VolumeHookPolicy covers, so
	// its hooks did not run.
	EventReasonHookPolicyBypassed = "HookPolicyBypassed"

	// EventReasonDegradedReadEIO means a read was failed with EIO because the
	// data could not be safely rebuilt from parity: a crash left some stripes
	// unscrubbed and a disk failed before the startup scrub could repair them.
	EventReasonDegradedReadEIO = "DegradedReadEIO"
)
