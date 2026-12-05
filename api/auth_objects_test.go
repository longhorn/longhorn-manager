package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clienttesting "k8s.io/client-go/testing"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	objectTestOtherVolume  = "vol-2"
	objectTestBackupVolume = "bv-1"
	// objectTestBackedUpVolume is the volume whose backups the backup volume
	// holds. A backup volume is not named after it.
	objectTestBackedUpVolume = "vol-src"
	objectTestEngineImage    = "longhornio/longhorn-engine:test"
)

// add puts an object into the fake cluster and into the cache the datastore
// reads from.
func (c inputTestCluster) add(obj metav1.Object) {
	c.t.Helper()
	obj.SetNamespace(authTestNamespace)
	lh := c.env.lhClient.LonghornV1beta2()
	informers := c.env.informers.LhInformerFactory.Longhorn().V1beta2()
	var err error
	switch o := obj.(type) {
	case *longhorn.Replica:
		_, err = lh.Replicas(authTestNamespace).Create(c.t.Context(), o, metav1.CreateOptions{})
		require.NoError(c.t, informers.Replicas().Informer().GetIndexer().Add(o))
	case *longhorn.Snapshot:
		_, err = lh.Snapshots(authTestNamespace).Create(c.t.Context(), o, metav1.CreateOptions{})
		require.NoError(c.t, informers.Snapshots().Informer().GetIndexer().Add(o))
	case *longhorn.BackupVolume:
		_, err = lh.BackupVolumes(authTestNamespace).Create(c.t.Context(), o, metav1.CreateOptions{})
		require.NoError(c.t, informers.BackupVolumes().Informer().GetIndexer().Add(o))
	case *longhorn.Backup:
		_, err = lh.Backups(authTestNamespace).Create(c.t.Context(), o, metav1.CreateOptions{})
		require.NoError(c.t, informers.Backups().Informer().GetIndexer().Add(o))
	case *longhorn.BackupTarget:
		_, err = lh.BackupTargets(authTestNamespace).Create(c.t.Context(), o, metav1.CreateOptions{})
		require.NoError(c.t, informers.BackupTargets().Informer().GetIndexer().Add(o))
	case *longhorn.BackingImage:
		_, err = lh.BackingImages(authTestNamespace).Create(c.t.Context(), o, metav1.CreateOptions{})
		require.NoError(c.t, informers.BackingImages().Informer().GetIndexer().Add(o))
	case *longhorn.Setting:
		require.NoError(c.t, informers.Settings().Informer().GetIndexer().Add(o))
	case *longhorn.EngineImage:
		require.NoError(c.t, informers.EngineImages().Informer().GetIndexer().Add(o))
	case *longhorn.Node:
		require.NoError(c.t, informers.Nodes().Informer().GetIndexer().Update(o))
	default:
		c.t.Fatalf("no fake cluster support for %T", obj)
	}
	require.NoError(c.t, err)
}

func (c inputTestCluster) replica(name, volume string) {
	c.t.Helper()
	c.add(&longhorn.Replica{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: types.GetVolumeLabels(volume)},
		Spec: longhorn.ReplicaSpec{
			InstanceSpec: longhorn.InstanceSpec{VolumeName: volume, NodeID: authTestNode},
			DiskID:       "disk-uuid-1",
			FailedAt:     "2026-11-30T00:00:00Z",
		},
	})
}

func (c inputTestCluster) snapshot(name, volume string) {
	c.t.Helper()
	c.add(&longhorn.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: types.GetVolumeLabels(volume)},
		Spec:       longhorn.SnapshotSpec{Volume: volume},
	})
}

// backupVolume adds the backup volume that holds the backups of a volume on
// the test backup target.
func (c inputTestCluster) backupVolume(name, volume string) {
	c.t.Helper()
	c.add(&longhorn.BackupVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: types.GetBackupVolumeWithBackupTargetLabels(inputTestBackupTarget, volume)},
		Spec:       longhorn.BackupVolumeSpec{BackupTargetName: inputTestBackupTarget, VolumeName: volume},
	})
}

// backup adds a backup of a volume on the test backup target.
func (c inputTestCluster) backup(name, volume string) {
	c.t.Helper()
	c.add(&longhorn.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: types.GetBackupVolumeWithBackupTargetLabels(inputTestBackupTarget, volume)},
	})
}

// defaultEngineImageOnNode makes the node of the test the one that the
// routes forwarded to a node with the default engine image run on.
func (c inputTestCluster) defaultEngineImageOnNode() {
	c.t.Helper()
	c.add(&longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameDefaultEngineImage)},
		Value:      objectTestEngineImage,
	})
	c.add(&longhorn.EngineImage{
		ObjectMeta: metav1.ObjectMeta{Name: types.GetEngineImageChecksumName(objectTestEngineImage)},
		Status: longhorn.EngineImageStatus{
			State:             longhorn.EngineImageStateDeployed,
			NodeDeploymentMap: map[string]bool{authTestNode: true},
		},
	})
	c.add(&longhorn.Node{
		ObjectMeta: metav1.ObjectMeta{Name: authTestNode},
		Spec:       longhorn.NodeSpec{Name: authTestNode, AllowScheduling: true},
		Status: longhorn.NodeStatus{
			Conditions: []longhorn.Condition{{Type: longhorn.NodeConditionTypeReady, Status: longhorn.ConditionStatusTrue}},
			DiskStatus: map[string]*longhorn.DiskStatus{
				"disk-1": {
					DiskUUID:   "disk-uuid-1",
					Conditions: []longhorn.Condition{{Type: longhorn.DiskConditionTypeSchedulable, Status: longhorn.ConditionStatusTrue}},
				},
			},
		},
	})
}

// standbyVolume adds a volume that is restored from the backups of another
// volume and waits to be activated.
func (c inputTestCluster) standbyVolume() {
	c.t.Helper()
	c.volume(func(v *longhorn.Volume) {
		v.Labels = map[string]string{types.LonghornLabelBackupVolume: objectTestBackedUpVolume}
		v.Spec.Standby = true
		v.Spec.BackupTargetName = inputTestBackupTarget
		v.Status.IsStandby = true
	})
}

func lhCheck(verb, resource, name string) askedCheck {
	return askedCheck{verb: verb, group: lhGroup, resource: resource, namespace: authTestNamespace, name: name}
}

func lhWrote(verb, resource string) func(env *authTestEnv) bool {
	return func(env *authTestEnv) bool { return wrote(env.lhClient.Actions(), verb, resource) }
}

// deleted reports whether the handler deleted the named object.
func deleted(resource, name string) func(env *authTestEnv) bool {
	return func(env *authTestEnv) bool {
		return slices.ContainsFunc(env.lhClient.Actions(), func(action clienttesting.Action) bool {
			del, ok := action.(clienttesting.DeleteAction)
			return ok && action.Matches("delete", resource) && del.GetName() == name
		})
	}
}

// TestAuthEndpointsWithChecksOnOtherLonghornObjects covers every endpoint
// that needs a permission on a Longhorn object which its body or the cluster
// state names: with the permissions of its URL alone the handler does not
// run, and with all of them it does.
func TestAuthEndpointsWithChecksOnOtherLonghornObjects(t *testing.T) {
	updateVolume := lhCheck("update", "volumes", inputTestVolume)
	cacheCreatedBackingImages := func(c inputTestCluster) {
		cacheCreated(c.env, "backingimages", c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackingImages().Informer().GetIndexer().Add)
	}
	cacheCreatedVolumes := func(c inputTestCluster) {
		cacheCreated(c.env, "volumes", c.env.informers.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add)
	}

	runInputCheckCases(t, []inputCheckCase{
		{
			name: "salvage",
			setup: func(c inputTestCluster) {
				c.defaultEngineImageOnNode()
				c.volume(func(v *longhorn.Volume) { v.Status.Robustness = longhorn.VolumeRobustnessFaulted })
				c.replica("vol-1-r-a", inputTestVolume)
				c.replica("vol-1-r-b", inputTestVolume)
			},
			method:    "POST",
			path:      "/v1/volumes/vol-1?action=salvage",
			body:      `{"names":["vol-1-r-a","vol-1-r-b"]}`,
			urlChecks: []askedCheck{updateVolume},
			inputChecks: []askedCheck{
				lhCheck("update", "replicas", "vol-1-r-a"),
				lhCheck("update", "replicas", "vol-1-r-b"),
			},
			ran:          lhWrote("update", "replicas"),
			expectStatus: http.StatusOK,
		},
		{
			name: "activate",
			setup: func(c inputTestCluster) {
				c.standbyVolume()
				c.backupVolume(objectTestBackupVolume, objectTestBackedUpVolume)
				c.backupVolume("bv-of-another-volume", objectTestOtherVolume)
			},
			method:      "POST",
			path:        "/v1/volumes/vol-1?action=activate",
			body:        `{"frontend":"blockdev"}`,
			urlChecks:   []askedCheck{updateVolume},
			inputChecks: []askedCheck{lhCheck("update", "backupvolumes", objectTestBackupVolume)},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "update", "backupvolumes") && wrote(env.lhClient.Actions(), "update", "volumes")
			},
			expectStatus: http.StatusOK,
		},
		{
			name:         "activate a volume whose backup volume is gone",
			setup:        func(c inputTestCluster) { c.standbyVolume() },
			method:       "POST",
			path:         "/v1/volumes/vol-1?action=activate",
			body:         `{"frontend":"blockdev"}`,
			urlChecks:    []askedCheck{updateVolume},
			ran:          lhWrote("update", "volumes"),
			expectStatus: http.StatusOK,
		},
		{
			name:         "update the backup target of a volume",
			setup:        func(c inputTestCluster) { c.volume(nil) },
			method:       "POST",
			path:         "/v1/volumes/vol-1?action=updateBackupTargetName",
			body:         `{"backupTargetName":"target-1"}`,
			urlChecks:    []askedCheck{updateVolume},
			inputChecks:  []askedCheck{lhCheck("get", "backuptargets", inputTestBackupTarget)},
			ran:          lhWrote("update", "volumes"),
			expectStatus: http.StatusOK,
		},
		{
			name: "replica remove",
			setup: func(c inputTestCluster) {
				c.volume(nil)
				c.replica("vol-1-r-a", inputTestVolume)
			},
			method:       "POST",
			path:         "/v1/volumes/vol-1?action=replicaRemove",
			body:         `{"name":"vol-1-r-a"}`,
			urlChecks:    []askedCheck{updateVolume},
			inputChecks:  []askedCheck{lhCheck("delete", "replicas", "vol-1-r-a")},
			ran:          deleted("replicas", "vol-1-r-a"),
			expectStatus: http.StatusOK,
		},
		{
			// The handler asks the engine of the volume, which the fake
			// cluster does not have: it fails once it is reached.
			name:         "snapshot delete",
			setup:        func(c inputTestCluster) { c.volume(nil) },
			method:       "POST",
			path:         "/v1/volumes/vol-1?action=snapshotDelete",
			body:         `{"name":"snap-1"}`,
			urlChecks:    []askedCheck{updateVolume},
			inputChecks:  []askedCheck{lhCheck("delete", "snapshots", "snap-1")},
			expectStatus: http.StatusInternalServerError,
		},
		{
			name: "snapshot CR get",
			setup: func(c inputTestCluster) {
				c.volume(nil)
				c.snapshot("snap-1", inputTestVolume)
			},
			method:       "POST",
			path:         "/v1/volumes/vol-1?action=snapshotCRGet",
			body:         `{"name":"snap-1"}`,
			inputChecks:  []askedCheck{lhCheck("get", "snapshots", "snap-1")},
			expectStatus: http.StatusOK,
		},
		{
			name: "snapshot CR delete",
			setup: func(c inputTestCluster) {
				c.volume(nil)
				c.snapshot("snap-1", inputTestVolume)
			},
			method:       "POST",
			path:         "/v1/volumes/vol-1?action=snapshotCRDelete",
			body:         `{"name":"snap-1"}`,
			urlChecks:    []askedCheck{updateVolume},
			inputChecks:  []askedCheck{lhCheck("delete", "snapshots", "snap-1")},
			ran:          deleted("snapshots", "snap-1"),
			expectStatus: http.StatusOK,
		},
		{
			name: "backup get",
			setup: func(c inputTestCluster) {
				c.defaultEngineImageOnNode()
				c.backupVolume(objectTestBackupVolume, objectTestBackedUpVolume)
				c.backup("backup-1", objectTestBackedUpVolume)
			},
			method:       "POST",
			path:         "/v1/backupvolumes/bv-1?action=backupGet",
			body:         `{"name":"backup-1"}`,
			inputChecks:  []askedCheck{lhCheck("get", "backups", "backup-1")},
			expectStatus: http.StatusOK,
		},
		{
			name: "backup delete",
			setup: func(c inputTestCluster) {
				c.defaultEngineImageOnNode()
				c.backupVolume(objectTestBackupVolume, objectTestBackedUpVolume)
				c.backup("backup-1", objectTestBackedUpVolume)
			},
			method:       "POST",
			path:         "/v1/backupvolumes/bv-1?action=backupDelete",
			body:         `{"name":"backup-1"}`,
			urlChecks:    []askedCheck{lhCheck("get", "backupvolumes", objectTestBackupVolume)},
			inputChecks:  []askedCheck{lhCheck("delete", "backups", "backup-1")},
			ran:          deleted("backups", "backup-1"),
			expectStatus: http.StatusOK,
		},
		{
			name: "volume create with a backing image to restore",
			setup: func(c inputTestCluster) {
				c.defaultEngineImageOnNode()
				c.add(&longhorn.Setting{ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameBackupConcurrentLimit)}, Value: "2"})
				// The backup of image-1 on the default backup target.
				bbi := &longhorn.BackupBackingImage{
					ObjectMeta: metav1.ObjectMeta{
						Name:      inputTestBBI,
						Namespace: authTestNamespace,
						Labels:    types.GetBackingImageWithBackupTargetLabels(types.DefaultBackupTargetName, "image-1"),
					},
					Spec: longhorn.BackupBackingImageSpec{BackingImage: "image-1", BackupTargetName: types.DefaultBackupTargetName},
				}
				require.NoError(c.t, c.env.informers.LhInformerFactory.Longhorn().V1beta2().BackupBackingImages().Informer().GetIndexer().Add(bbi))
				cacheCreatedBackingImages(c)
				cacheCreatedVolumes(c)
			},
			method:      "POST",
			path:        "/v1/volumes",
			body:        `{"name":"vol-9","size":"1Gi","numberOfReplicas":1,"backingImage":"image-1"}`,
			urlChecks:   []askedCheck{lhCheck("create", "volumes", "")},
			inputChecks: []askedCheck{lhCheck("create", "backingimages", "")},
			ran: func(env *authTestEnv) bool {
				return wrote(env.lhClient.Actions(), "create", "backingimages") && wrote(env.lhClient.Actions(), "create", "volumes")
			},
			expectStatus: http.StatusOK,
		},
		{
			name: "volume create with an existing backing image",
			setup: func(c inputTestCluster) {
				c.defaultEngineImageOnNode()
				c.add(&longhorn.BackingImage{
					ObjectMeta: metav1.ObjectMeta{Name: "image-1"},
					Spec:       longhorn.BackingImageSpec{DataEngine: longhorn.DataEngineTypeV1},
				})
				cacheCreatedVolumes(c)
			},
			method:       "POST",
			path:         "/v1/volumes",
			body:         `{"name":"vol-9","size":"1Gi","numberOfReplicas":1,"backingImage":"image-1"}`,
			urlChecks:    []askedCheck{lhCheck("create", "volumes", "")},
			ran:          lhWrote("create", "volumes"),
			expectStatus: http.StatusOK,
		},
		{
			name: "volume create without a backing image",
			setup: func(c inputTestCluster) {
				c.defaultEngineImageOnNode()
				cacheCreatedVolumes(c)
			},
			method:       "POST",
			path:         "/v1/volumes",
			body:         `{"name":"vol-9","size":"1Gi","numberOfReplicas":1}`,
			urlChecks:    []askedCheck{lhCheck("create", "volumes", "")},
			ran:          lhWrote("create", "volumes"),
			expectStatus: http.StatusOK,
		},
		{
			name:         "backing image export from a volume",
			setup:        cacheCreatedBackingImages,
			method:       "POST",
			path:         "/v1/backingimages",
			body:         `{"name":"image-2","sourceType":"export-from-volume","parameters":{"volume-name":"vol-1","export-type":"raw"}}`,
			urlChecks:    []askedCheck{lhCheck("create", "backingimages", "")},
			inputChecks:  []askedCheck{updateVolume},
			ran:          lhWrote("create", "backingimages"),
			expectStatus: http.StatusOK,
		},
		{
			name:         "backing image clone",
			setup:        cacheCreatedBackingImages,
			method:       "POST",
			path:         "/v1/backingimages",
			body:         `{"name":"image-2","sourceType":"clone","parameters":{"backing-image":"image-1","encryption":"ignore"}}`,
			urlChecks:    []askedCheck{lhCheck("create", "backingimages", "")},
			inputChecks:  []askedCheck{lhCheck("get", "backingimages", "image-1")},
			ran:          lhWrote("create", "backingimages"),
			expectStatus: http.StatusOK,
		},
		{
			name:         "backing image restore",
			setup:        cacheCreatedBackingImages,
			method:       "POST",
			path:         "/v1/backingimages",
			body:         `{"name":"image-2","sourceType":"restore","parameters":{"backup-url":"s3://bucket@region/?backingImage=image-1"}}`,
			urlChecks:    []askedCheck{lhCheck("create", "backingimages", "")},
			inputChecks:  []askedCheck{lhCheck("list", "backupbackingimages", "")},
			ran:          lhWrote("create", "backingimages"),
			expectStatus: http.StatusOK,
		},
		{
			name: "system restore create",
			setup: func(c inputTestCluster) {
				cacheCreated(c.env, "systemrestores", c.env.informers.LhInformerFactory.Longhorn().V1beta2().SystemRestores().Informer().GetIndexer().Add)
			},
			method:       "POST",
			path:         "/v1/systemrestores",
			body:         `{"name":"restore-1","systemBackup":"system-backup-1"}`,
			urlChecks:    []askedCheck{lhCheck("create", "systemrestores", "")},
			inputChecks:  []askedCheck{lhCheck("get", "systembackups", "system-backup-1")},
			ran:          lhWrote("create", "systemrestores"),
			expectStatus: http.StatusOK,
		},
	})
}

// An endpoint that takes the name of its target from the body acts on that
// target whatever the object in the URL. With every permission a caller is
// still refused a target that belongs to another object than the one in the
// URL.
func TestAuthBodyNamedObjectOfAnotherParentIsRefused(t *testing.T) {
	testCases := []struct {
		name   string
		setup  func(c inputTestCluster)
		path   string
		body   string
		rule   string
		refuse string
		// ran reports whether the handler acted on the object of the body.
		ran func(env *authTestEnv, rec *httptest.ResponseRecorder) bool
		// missing is a permission on the object of the body. Without it the
		// caller is told about the permission, not about the object.
		missing string
	}{
		{
			name: "replica remove",
			setup: func(c inputTestCluster) {
				c.volume(nil)
				c.replica("vol-2-r-a", objectTestOtherVolume)
			},
			path:   "/v1/volumes/vol-1?action=replicaRemove",
			body:   `{"name":"vol-2-r-a"}`,
			rule:   "the replica the body names is a replica of the volume in the URL",
			refuse: `replica \"vol-2-r-a\" is not a replica of volume \"vol-1\"`,
			ran: func(env *authTestEnv, _ *httptest.ResponseRecorder) bool {
				return deleted("replicas", "vol-2-r-a")(env)
			},
			missing: "delete replicas",
		},
		{
			name: "snapshot CR get",
			setup: func(c inputTestCluster) {
				c.volume(nil)
				c.snapshot("snap-of-vol-2", objectTestOtherVolume)
			},
			path:   "/v1/volumes/vol-1?action=snapshotCRGet",
			body:   `{"name":"snap-of-vol-2"}`,
			rule:   "the snapshot the body names, when it exists, is a snapshot of the volume in the URL",
			refuse: `snapshot \"snap-of-vol-2\" is not a snapshot of volume \"vol-1\"`,
			ran: func(_ *authTestEnv, rec *httptest.ResponseRecorder) bool {
				return rec.Code == http.StatusOK && strings.Contains(rec.Body.String(), `"volume":"vol-2"`)
			},
			missing: "get snapshots",
		},
		{
			name: "snapshot CR delete",
			setup: func(c inputTestCluster) {
				c.volume(nil)
				c.snapshot("snap-of-vol-2", objectTestOtherVolume)
			},
			path:   "/v1/volumes/vol-1?action=snapshotCRDelete",
			body:   `{"name":"snap-of-vol-2"}`,
			rule:   "the snapshot the body names, when it exists, is a snapshot of the volume in the URL",
			refuse: `snapshot \"snap-of-vol-2\" is not a snapshot of volume \"vol-1\"`,
			ran: func(env *authTestEnv, _ *httptest.ResponseRecorder) bool {
				return deleted("snapshots", "snap-of-vol-2")(env)
			},
			missing: "delete snapshots",
		},
		{
			name: "backup target update",
			setup: func(c inputTestCluster) {
				c.backupTarget()
				c.add(&longhorn.BackupTarget{ObjectMeta: metav1.ObjectMeta{Name: "target-2"}, Status: longhorn.BackupTargetStatus{OwnerID: authTestNode}})
			},
			path:   "/v1/backuptargets/target-1?action=backupTargetUpdate",
			body:   `{"name":"target-2","backupTargetURL":"nfs://server/path","pollInterval":"300"}`,
			rule:   "the backup target the body names is the one in the URL",
			refuse: `backup target \"target-2\" in the body is not backup target \"target-1\" of the URL`,
			ran: func(env *authTestEnv, _ *httptest.ResponseRecorder) bool {
				return wrote(env.lhClient.Actions(), "update", "backuptargets")
			},
		},
		{
			name: "backup get",
			setup: func(c inputTestCluster) {
				c.defaultEngineImageOnNode()
				c.backupVolume(objectTestBackupVolume, objectTestBackedUpVolume)
				c.backupVolume("bv-2", objectTestOtherVolume)
				c.backup("backup-of-vol-2", objectTestOtherVolume)
			},
			path:   "/v1/backupvolumes/bv-1?action=backupGet",
			body:   `{"name":"backup-of-vol-2"}`,
			rule:   "the backup the body names, when it exists, is a backup of the backup volume in the URL",
			refuse: `backup \"backup-of-vol-2\" is not a backup of backup volume \"bv-1\"`,
			ran: func(_ *authTestEnv, rec *httptest.ResponseRecorder) bool {
				return rec.Code == http.StatusOK && strings.Contains(rec.Body.String(), `"name":"backup-of-vol-2"`)
			},
			missing: "get backups",
		},
		{
			name: "backup delete",
			setup: func(c inputTestCluster) {
				c.defaultEngineImageOnNode()
				c.backupVolume(objectTestBackupVolume, objectTestBackedUpVolume)
				c.backupVolume("bv-2", objectTestOtherVolume)
				c.backup("backup-of-vol-2", objectTestOtherVolume)
			},
			path:   "/v1/backupvolumes/bv-1?action=backupDelete",
			body:   `{"name":"backup-of-vol-2"}`,
			rule:   "the backup the body names, when it exists, is a backup of the backup volume in the URL",
			refuse: `backup \"backup-of-vol-2\" is not a backup of backup volume \"bv-1\"`,
			ran: func(env *authTestEnv, _ *httptest.ResponseRecorder) bool {
				return deleted("backups", "backup-of-vol-2")(env)
			},
			missing: "delete backups",
		},
	}

	build := func(t *testing.T, mode AuthMode, setup func(inputTestCluster), allow func(askedCheck) bool) *authTestEnv {
		t.Helper()
		env := &authTestEnv{
			authn:   &fakeAuthenticator{},
			locator: &fakeNodeLocator{addresses: map[string]string{authTestNode: "example.com"}},
		}
		env.build(t, func(logger logrus.FieldLogger) *Auth {
			return NewAuth(mode, authTestNamespace, env.authn, &policyAuthorizer{allow: allow}, logger)
		})
		setup(inputTestCluster{t: t, env: env})
		env.lhClient.ClearActions()
		return env
	}

	for _, tc := range testCases {
		t.Run(tc.name+", enforced", func(t *testing.T) {
			env := build(t, AuthModeEnforced, tc.setup, allowEverything)

			rec := env.do("POST", tc.path, tokenDedicatedAudience, tc.body)

			assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), tc.refuse)
			assert.False(t, tc.ran(env, rec), "the handler must not act on the object")
			assert.Contains(t, env.decisionLogs(), "input rule: "+tc.rule+" -> deny")
		})
		t.Run(tc.name+", audit", func(t *testing.T) {
			env := build(t, AuthModeAudit, tc.setup, allowEverything)

			rec := env.do("POST", tc.path, tokenDedicatedAudience, tc.body)

			assert.True(t, tc.ran(env, rec), "audit mode never blocks: %v", rec.Body.String())
			assert.Contains(t, env.decisionLogs(), "input rule: "+tc.rule+" -> deny")
		})
		t.Run(tc.name+", disabled", func(t *testing.T) {
			env := build(t, AuthModeDisabled, tc.setup, allowNothing)

			rec := env.do("POST", tc.path, "", tc.body)

			assert.True(t, tc.ran(env, rec), "the handler acts as before: %v", rec.Body.String())
		})
		if tc.missing == "" {
			continue
		}
		t.Run(tc.name+", without the permission on the object", func(t *testing.T) {
			env := build(t, AuthModeEnforced, tc.setup, func(question askedCheck) bool {
				return question.verb+" "+question.resource != tc.missing
			})

			rec := env.do("POST", tc.path, tokenDedicatedAudience, tc.body)

			assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), `is not allowed to `+tc.missing)
			assert.NotContains(t, rec.Body.String(), tc.refuse, "whose object it is must not be told")
			assert.False(t, tc.ran(env, rec))
		})
	}
}

// The object the body names is of the right parent: the rule is logged as
// passed, after the checks.
func TestAuthBodyNamedObjectOfURLParentIsLoggedAsAllowed(t *testing.T) {
	env, _ := buildInputCheckEnv(t, AuthModeEnforced, func(c inputTestCluster) {
		c.volume(nil)
		c.replica("vol-1-r-a", inputTestVolume)
	}, []askedCheck{lhCheck("update", "volumes", inputTestVolume), lhCheck("delete", "replicas", "vol-1-r-a")})

	rec := env.do("POST", "/v1/volumes/vol-1?action=replicaRemove", tokenDedicatedAudience, `{"name":"vol-1-r-a"}`)

	assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Equal(t, []string{
		`update volumes.longhorn.io "vol-1" in namespace "longhorn-system" -> allow`,
		`delete replicas.longhorn.io "vol-1-r-a" in namespace "longhorn-system" -> allow`,
		`input rule: the replica the body names is a replica of the volume in the URL -> allow`,
	}, env.decisionLogs())
}

// A replica that does not exist is no replica of the volume either.
func TestAuthReplicaRemoveOfMissingReplicaIsRefused(t *testing.T) {
	env, _ := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)
	inputTestCluster{t: t, env: env}.volume(nil)

	rec := env.do("POST", "/v1/volumes/vol-1?action=replicaRemove", tokenDedicatedAudience, `{"name":"missing"}`)

	assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), `replica \"missing\" is not a replica of volume \"vol-1\"`)
}

// Deleting a snapshot or a backup that is already gone keeps succeeding, as
// the CSI plugin expects of a delete it repeats.
func TestAuthDeleteOfMissingBodyNamedObjectIsLeftToHandler(t *testing.T) {
	t.Run("snapshot CR", func(t *testing.T) {
		env, _ := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)
		inputTestCluster{t: t, env: env}.volume(nil)

		rec := env.do("POST", "/v1/volumes/vol-1?action=snapshotCRDelete", tokenDedicatedAudience, `{"name":"missing"}`)

		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	})
	t.Run("backup", func(t *testing.T) {
		env, _ := buildInputCheckEnv(t, AuthModeEnforced, func(c inputTestCluster) {
			c.defaultEngineImageOnNode()
			c.backupVolume(objectTestBackupVolume, objectTestBackedUpVolume)
		}, []askedCheck{lhCheck("get", "backupvolumes", objectTestBackupVolume), lhCheck("delete", "backups", "missing")})

		rec := env.do("POST", "/v1/backupvolumes/bv-1?action=backupDelete", tokenDedicatedAudience, `{"name":"missing"}`)

		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	})
}

// A rule that cannot be evaluated fails closed, and is no reason to block in
// audit mode.
func TestAuthInputRuleErrorFailsClosed(t *testing.T) {
	mount := func(env *authTestEnv) (http.Handler, *int) {
		router, registry := newRouter(env.server)
		rt := &routeRegistrar{router: router, schemas: NewSchema(), auth: env.server.auth, registry: registry}
		handled := 0
		rt.actionInput("/v1/volumes/{name}", "inputTest", checks{update("volumes").NameFromURL("name")}, withInput(
			nil,
			func(*http.Request, *inputTestInput) (checks, error) { return nil, nil },
			func(rw http.ResponseWriter, _ *http.Request, _ *inputTestInput) error {
				handled++
				rw.WriteHeader(http.StatusNoContent)
				return nil
			}).onlyIf("the cluster state can be read", func(*http.Request, *inputTestInput) (string, error) {
			return "", fmt.Errorf("cannot read the cluster state")
		}))
		return router, &handled
	}
	do := func(router http.Handler, token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", inputTestPath, strings.NewReader(inputTestBody))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	t.Run("enforced", func(t *testing.T) {
		env, _ := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)
		router, handled := mount(env)

		rec := do(router, tokenDedicatedAudience)

		assert.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "cannot read the cluster state")
		assert.Zero(t, *handled, "the handler must not run")
		assert.Contains(t, env.decisionLogs(), "input rule: the cluster state can be read -> error")
	})
	t.Run("audit", func(t *testing.T) {
		env, _ := newPolicyTestEnv(t, AuthModeAudit, allowEverything)
		router, handled := mount(env)

		rec := do(router, tokenDedicatedAudience)

		assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		assert.Equal(t, 1, *handled)
		assert.Contains(t, env.decisionLogs(), "input rule: the cluster state can be read -> error")
	})
	t.Run("disabled mode does not evaluate the rule", func(t *testing.T) {
		env, _ := newPolicyTestEnv(t, AuthModeDisabled, allowNothing)
		router, handled := mount(env)

		rec := do(router, "")

		assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
		assert.Equal(t, 1, *handled)
	})
}

// A request that names another backup target than its URL is refused before
// the owner of the target in the URL is looked up, and is never forwarded.
func TestAuthBackupTargetUpdateOfAnotherTargetIsNotForwarded(t *testing.T) {
	peer := newRecordingUpstream(t)
	env, locator, _ := newForwardTestEnv(t, AuthModeEnforced, map[string]string{forwardTestPeerNode: peer.address()}, "update backuptargets", "get secrets")
	for _, name := range []string{inputTestBackupTarget, "target-2"} {
		require.NoError(t, env.informers.LhInformerFactory.Longhorn().V1beta2().BackupTargets().Informer().GetIndexer().Add(&longhorn.BackupTarget{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: authTestNamespace},
			Status:     longhorn.BackupTargetStatus{OwnerID: forwardTestPeerNode},
		}))
	}

	rec := env.do("POST", "/v1/backuptargets/target-1?action=backupTargetUpdate", tokenDedicatedAudience,
		`{"name":"target-2","backupTargetURL":"nfs://server/path","pollInterval":"300"}`)

	assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	assert.Zero(t, locator.lookupCount(), "the forward target must not be looked up")
	assert.Empty(t, peer.received(), "nothing must be forwarded")
}

// The snapshot and backup actions that are forwarded hand the original body
// to the manager they forward to, which decodes and verifies it again.
func TestAuthForwardedActionsWithInputChecksCarryOriginalBody(t *testing.T) {
	const body = "{ \"name\" :\"object-1\",\n \"unknown\": 1 }"

	testCases := []struct {
		name        string
		path        string
		permissions []string
		// seed makes the peer node the target of the forwarder.
		seed            func(t *testing.T, env *authTestEnv)
		expectQuestions []string
	}{
		{
			name:        "snapshot delete",
			path:        "/v1/volumes/vol-1?action=snapshotDelete",
			permissions: []string{"update volumes", "delete snapshots"},
			seed: func(t *testing.T, env *authTestEnv) {
				volume := &longhorn.Volume{
					ObjectMeta: metav1.ObjectMeta{Name: inputTestVolume, Namespace: authTestNamespace},
					Status:     longhorn.VolumeStatus{OwnerID: forwardTestPeerNode},
				}
				require.NoError(t, env.informers.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(volume))
			},
			expectQuestions: []string{"update volumes vol-1", "delete snapshots object-1"},
		},
		{
			name:            "backup get",
			path:            "/v1/backupvolumes/bv-1?action=backupGet",
			permissions:     []string{"get backups"},
			seed:            defaultEngineImageOnPeer,
			expectQuestions: []string{"get backups object-1"},
		},
		{
			name:            "backup delete",
			path:            "/v1/backupvolumes/bv-1?action=backupDelete",
			permissions:     []string{"get backupvolumes", "delete backups"},
			seed:            defaultEngineImageOnPeer,
			expectQuestions: []string{"get backupvolumes bv-1", "delete backups object-1"},
		},
		{
			name:            "volume create",
			path:            "/v1/volumes",
			permissions:     []string{"create volumes"},
			seed:            defaultEngineImageOnPeer,
			expectQuestions: []string{"create volumes "},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			peer := newRecordingUpstream(t)
			env, _, authz := newForwardTestEnv(t, AuthModeEnforced, map[string]string{forwardTestPeerNode: peer.address()}, tc.permissions...)
			tc.seed(t, env)

			rec := env.do("POST", tc.path, tokenDedicatedAudience, body)

			assert.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
			assert.Equal(t, tc.expectQuestions, authz.questions())
			received := peer.received()
			require.Len(t, received, 1)
			assert.Equal(t, body, received[0].body)
			assert.Equal(t, forwardedCredential(AuthModeEnforced, tokenDedicatedAudience), received[0].header.Get("Authorization"))
		})
		t.Run(tc.name+", without the last permission", func(t *testing.T) {
			peer := newRecordingUpstream(t)
			env, locator, _ := newForwardTestEnv(t, AuthModeEnforced, map[string]string{forwardTestPeerNode: peer.address()}, tc.permissions[:len(tc.permissions)-1]...)
			tc.seed(t, env)

			rec := env.do("POST", tc.path, tokenDedicatedAudience, body)

			assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			assert.Zero(t, locator.lookupCount(), "the forward target must not be looked up")
			assert.Empty(t, peer.received(), "nothing must be forwarded")
		})
	}
}

// defaultEngineImageOnPeer makes the peer node the only one that is ready
// and has the default engine image.
func defaultEngineImageOnPeer(t *testing.T, env *authTestEnv) {
	t.Helper()
	informers := env.informers.LhInformerFactory.Longhorn().V1beta2()
	require.NoError(t, informers.Settings().Informer().GetIndexer().Add(&longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameDefaultEngineImage), Namespace: authTestNamespace},
		Value:      objectTestEngineImage,
	}))
	require.NoError(t, informers.EngineImages().Informer().GetIndexer().Add(&longhorn.EngineImage{
		ObjectMeta: metav1.ObjectMeta{Name: types.GetEngineImageChecksumName(objectTestEngineImage), Namespace: authTestNamespace},
		Status: longhorn.EngineImageStatus{
			State:             longhorn.EngineImageStateDeployed,
			NodeDeploymentMap: map[string]bool{forwardTestPeerNode: true},
		},
	}))
	require.NoError(t, informers.Nodes().Informer().GetIndexer().Add(&longhorn.Node{
		ObjectMeta: metav1.ObjectMeta{Name: forwardTestPeerNode, Namespace: authTestNamespace},
		Status: longhorn.NodeStatus{
			Conditions: []longhorn.Condition{{Type: longhorn.NodeConditionTypeReady, Status: longhorn.ConditionStatusTrue}},
		},
	}))
}

// The endpoints of the research list whose extra checks the route alone
// determines.
func TestAuthRouteDeterminedChecksOnOtherLonghornObjects(t *testing.T) {
	testCases := []struct {
		name   string
		method string
		path   string
		expect []askedCheck
	}{
		{
			name:   "snapshot create",
			method: "POST", path: "/v1/volumes/vol-1?action=snapshotCreate",
			expect: []askedCheck{lhCheck("update", "volumes", "vol-1"), lhCheck("create", "snapshots", "")},
		},
		{
			name:   "snapshot backup",
			method: "POST", path: "/v1/volumes/vol-1?action=snapshotBackup",
			expect: []askedCheck{lhCheck("update", "volumes", "vol-1"), lhCheck("create", "backups", "")},
		},
		{
			name:   "snapshot CR create",
			method: "POST", path: "/v1/volumes/vol-1?action=snapshotCRCreate",
			expect: []askedCheck{lhCheck("update", "volumes", "vol-1"), lhCheck("create", "snapshots", "")},
		},
		{
			name:   "backup target sync of all",
			method: "PUT", path: "/v1/backuptargets",
			expect: []askedCheck{lhCheck("update", "backuptargets", ""), lhCheck("list", "backuptargets", "")},
		},
		{
			name:   "backup volume sync of all",
			method: "PUT", path: "/v1/backupvolumes",
			expect: []askedCheck{lhCheck("update", "backupvolumes", ""), lhCheck("list", "backupvolumes", "")},
		},
		{
			name:   "backing image backup",
			method: "POST", path: "/v1/backingimages/image-1?action=backupBackingImageCreate",
			expect: []askedCheck{lhCheck("get", "backingimages", "image-1"), lhCheck("create", "backupbackingimages", "")},
		},
		{
			name:   "system backup create",
			method: "POST", path: "/v1/systembackups",
			expect: []askedCheck{lhCheck("create", "systembackups", "")},
		},
	}
	for _, tc := range testCases {
		// Each permission is needed on its own.
		for i, missing := range tc.expect {
			t.Run(fmt.Sprintf("%v, without %v %v", tc.name, missing.verb, missing.resource), func(t *testing.T) {
				env, authz := newPolicyTestEnv(t, AuthModeEnforced, func(question askedCheck) bool { return question != missing })

				rec := env.do(tc.method, tc.path, tokenDedicatedAudience, "{}")

				assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
				assert.Equal(t, tc.expect[:i+1], authz.questions())
			})
		}
		t.Run(tc.name+", every permission", func(t *testing.T) {
			env, authz := newPolicyTestEnv(t, AuthModeEnforced, allowEverything)

			rec := env.do(tc.method, tc.path, tokenDedicatedAudience, "{}")

			assert.NotContains(t, []int{http.StatusUnauthorized, http.StatusForbidden}, rec.Code, rec.Body.String())
			assert.Equal(t, tc.expect, authz.questions())
		})
	}
}

// The registry is what the permission document is generated from: it lists
// the condition an endpoint sets on the object its body names.
func TestAuthRegistryListsInputRules(t *testing.T) {
	env := newAuthTestEnv(t, AuthModeEnforced)
	_, registry := newRouter(env.server)

	rules := map[string]string{}
	for key, declaration := range registry.declarations {
		if declaration.inputRule != "" {
			rules[key] = declaration.inputRule
		}
	}

	const (
		snapshotRule = "the snapshot the body names, when it exists, is a snapshot of the volume in the URL"
		backupRule   = "the backup the body names, when it exists, is a backup of the backup volume in the URL"
	)
	assert.Equal(t, map[string]string{
		"POST /v1/volumes/{name}?action=replicaRemove":                        "the replica the body names is a replica of the volume in the URL",
		"POST /v1/volumes/{name}?action=snapshotCRGet":                        snapshotRule,
		"POST /v1/volumes/{name}?action=snapshotCRDelete":                     snapshotRule,
		"POST /v1/backuptargets/{backupTargetName}?action=backupTargetUpdate": "the backup target the body names is the one in the URL",
		"POST /v1/backupvolumes/{backupVolumeName}?action=backupGet":          backupRule,
		"POST /v1/backupvolumes/{backupVolumeName}?action=backupDelete":       backupRule,
	}, rules)
}

// A backup volume that does not exist has no backup, whatever the labels of
// the backup the body names.
func TestAuthBackupThroughMissingBackupVolumeIsRefused(t *testing.T) {
	for _, labeled := range []bool{true, false} {
		t.Run(fmt.Sprintf("backup with labels: %v", labeled), func(t *testing.T) {
			env, _ := buildInputCheckEnv(t, AuthModeEnforced, func(c inputTestCluster) {
				c.defaultEngineImageOnNode()
				backup := &longhorn.Backup{ObjectMeta: metav1.ObjectMeta{Name: "backup-1"}}
				if labeled {
					backup.Labels = types.GetBackupVolumeWithBackupTargetLabels(inputTestBackupTarget, objectTestBackedUpVolume)
				}
				c.add(backup)
			}, []askedCheck{lhCheck("get", "backupvolumes", "missing"), lhCheck("delete", "backups", "backup-1")})

			rec := env.do("POST", "/v1/backupvolumes/missing?action=backupDelete", tokenDedicatedAudience, `{"name":"backup-1"}`)

			assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
			assert.Contains(t, rec.Body.String(), `backup \"backup-1\" is not a backup of backup volume \"missing\"`)
			assert.False(t, deleted("backups", "backup-1")(env))
		})
	}
}
