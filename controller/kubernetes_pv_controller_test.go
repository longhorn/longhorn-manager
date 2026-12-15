package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stesting "k8s.io/client-go/testing"

	"github.com/longhorn/longhorn-manager/constant"
	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

const (
	TestWorkloadName = "test-statefulset"
	TestWorkloadKind = "StatefulSet"
)

type KubernetesTestCase struct {
	volume *longhorn.Volume
	pv     *corev1.PersistentVolume
	pvc    *corev1.PersistentVolumeClaim
	pods   []*corev1.Pod

	expectVolume *longhorn.Volume
	// expectEvents are the reasons of the events the sync records, in order.
	// Nil skips the check.
	expectEvents []string
	// expectSpecUpdates is the number of volume spec updates the sync makes.
	// The spec changes only with the inherited terms, and the terms and the
	// hold change in the same update.
	expectSpecUpdates int
}

func generateKubernetesTestCaseTemplate() *KubernetesTestCase {
	volume := newVolume(TestVolumeName, 2)
	pv := newPV()
	pvc := newPVC()
	pods := []*corev1.Pod{newPodWithPVC(TestPod1)}

	return &KubernetesTestCase{
		volume: volume,
		pv:     pv,
		pvc:    pvc,
		pods:   pods,

		expectVolume: nil,
	}
}

func (tc *KubernetesTestCase) copyCurrentToExpect() {
	tc.expectVolume = tc.volume.DeepCopy()
}

func newPV() *corev1.PersistentVolume {
	pvcFilesystemMode := corev1.PersistentVolumeFilesystem
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name: TestPVName,
		},
		Spec: corev1.PersistentVolumeSpec{
			Capacity: corev1.ResourceList{
				corev1.ResourceStorage: *resource.NewQuantity(1, resource.BinarySI),
			},
			VolumeMode:             &pvcFilesystemMode,
			PersistentVolumeSource: newPVSourceCSI(),
			ClaimRef: &corev1.ObjectReference{
				Name:      TestPVCName,
				Namespace: TestNamespace,
			},
			StorageClassName: TestStorageClassName,
		},
		Status: corev1.PersistentVolumeStatus{
			Phase: corev1.VolumeBound,
		},
	}
}

func newPVSourceCSI() corev1.PersistentVolumeSource {
	return corev1.PersistentVolumeSource{
		CSI: &corev1.CSIPersistentVolumeSource{
			Driver: types.LonghornDriverName,
			FSType: "ext4",
			VolumeAttributes: map[string]string{
				"numberOfReplicas":    "3",
				"staleReplicaTimeout": "30",
			},
			VolumeHandle: TestVolumeName,
		},
	}
}

func newPVC() *corev1.PersistentVolumeClaim {
	storageClassName := TestStorageClassName
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: TestPVCName,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: *resource.NewQuantity(1, resource.BinarySI),
				},
			},
			VolumeName:       TestPVName,
			StorageClassName: &storageClassName,
		},
	}
}

func newPodWithPVC(podName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: TestNamespace,
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind: TestWorkloadKind,
					Name: TestWorkloadName,
				},
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:            podName,
					Image:           "nginx:stable-alpine",
					ImagePullPolicy: corev1.PullIfNotPresent,
					VolumeMounts: []corev1.VolumeMount{
						{
							Name:      "vol",
							MountPath: "/data",
						},
					},
					Ports: []corev1.ContainerPort{
						{
							ContainerPort: 80,
						},
					},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "vol",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: TestPVCName,
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}
}

func newTestKubernetesPVController(lhClient *lhfake.Clientset, kubeClient *fake.Clientset, extensionsClient *apiextensionsfake.Clientset, informerFactories *util.InformerFactories) (*KubernetesPVController, error) {
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	logger := logrus.StandardLogger()
	kc, err := NewKubernetesPVController(logger, ds, scheme.Scheme, kubeClient)
	if err != nil {
		return nil, err
	}

	fakeRecorder := record.NewFakeRecorder(100)
	kc.eventRecorder = fakeRecorder
	for index := range kc.cacheSyncs {
		kc.cacheSyncs[index] = alwaysReady
	}
	kc.nowHandler = getTestNow

	return kc, nil
}

func (s *TestSuite) TestSyncKubernetesStatus(c *C) {
	deleteTime := metav1.Now()
	var workloads []longhorn.WorkloadStatus
	var tc *KubernetesTestCase
	testCases := map[string]*KubernetesTestCase{}

	// pod + pvc + pv + workload set
	tc = generateKubernetesTestCaseTemplate()
	tc.copyCurrentToExpect()
	tc.pv.Status.Phase = corev1.VolumeBound
	tc.pods = append(tc.pods, newPodWithPVC(TestPod2))
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		ws := longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		}
		workloads = append(workloads, ws)
	}
	tc.expectVolume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:          TestPVName,
		PVStatus:        string(corev1.VolumeBound),
		Namespace:       TestNamespace,
		PVCName:         TestPVCName,
		WorkloadsStatus: workloads,
	}
	testCases["all set"] = tc

	// volume unset
	tc = generateKubernetesTestCaseTemplate()
	tc.copyCurrentToExpect()
	tc.volume = nil
	tc.pv.Status.Phase = corev1.VolumeBound
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		ws := longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		}
		workloads = append(workloads, ws)
	}
	tc.expectVolume.Status.KubernetesStatus = longhorn.KubernetesStatus{}
	testCases["volume unset"] = tc

	// pv unset
	tc = generateKubernetesTestCaseTemplate()
	tc.copyCurrentToExpect()
	tc.pv = nil
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		ws := longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		}
		workloads = append(workloads, ws)
	}
	tc.expectVolume.Status.KubernetesStatus = longhorn.KubernetesStatus{}
	testCases["pv unset"] = tc

	// pvc unset
	tc = generateKubernetesTestCaseTemplate()
	tc.copyCurrentToExpect()
	tc.pv.Status.Phase = corev1.VolumeAvailable
	tc.pv.Spec.ClaimRef = nil
	tc.pvc = nil
	tc.expectVolume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:   TestPVName,
		PVStatus: string(corev1.VolumeAvailable),
	}
	testCases["pvc unset"] = tc

	// pod unset
	tc = generateKubernetesTestCaseTemplate()
	tc.copyCurrentToExpect()
	tc.pv.Status.Phase = corev1.VolumeBound
	tc.pods = nil
	tc.expectVolume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:    TestPVName,
		PVStatus:  string(corev1.VolumeBound),
		Namespace: TestNamespace,
		PVCName:   TestPVCName,
	}
	testCases["pod unset"] = tc

	// workload unset
	tc = generateKubernetesTestCaseTemplate()
	tc.copyCurrentToExpect()
	tc.pv.Status.Phase = corev1.VolumeBound
	tc.pods = append(tc.pods, newPodWithPVC(TestPod2))
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		p.OwnerReferences = nil
		ws := longhorn.WorkloadStatus{
			PodName:   p.Name,
			PodStatus: string(p.Status.Phase),
		}
		workloads = append(workloads, ws)
	}
	tc.expectVolume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:          TestPVName,
		PVStatus:        string(corev1.VolumeBound),
		Namespace:       TestNamespace,
		PVCName:         TestPVCName,
		WorkloadsStatus: workloads,
	}
	testCases["workload unset"] = tc

	// pod phase updated: running -> failed
	tc = generateKubernetesTestCaseTemplate()
	tc.pv.Status.Phase = corev1.VolumeBound
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		ws := longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		}
		workloads = append(workloads, ws)
	}
	tc.volume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:          TestPVName,
		PVStatus:        string(corev1.VolumeBound),
		Namespace:       TestNamespace,
		PVCName:         TestPVCName,
		WorkloadsStatus: workloads,
	}
	tc.copyCurrentToExpect()
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		p.Status.Phase = corev1.PodFailed
		ws := longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		}
		workloads = append(workloads, ws)
	}
	tc.expectVolume.Status.KubernetesStatus.WorkloadsStatus = workloads
	testCases["pod phase updated to 'failed'"] = tc

	// pod deletion requested (retain workload status)
	tc = generateKubernetesTestCaseTemplate()
	tc.pv.Status.Phase = corev1.VolumeBound
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		p.DeletionTimestamp = &deleteTime
		ws := longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		}
		workloads = append(workloads, ws)
	}
	tc.volume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:          TestPVName,
		PVStatus:        string(corev1.VolumeBound),
		Namespace:       TestNamespace,
		PVCName:         TestPVCName,
		WorkloadsStatus: workloads,
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.KubernetesStatus.LastPodRefAt = ""
	testCases["pod deletion requested"] = tc

	// pod deleted (set podLastRefAt)
	tc = generateKubernetesTestCaseTemplate()
	tc.pv.Status.Phase = corev1.VolumeBound
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		p.DeletionTimestamp = &deleteTime
		ws := longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		}
		workloads = append(workloads, ws)
	}
	tc.volume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:          TestPVName,
		PVStatus:        string(corev1.VolumeBound),
		Namespace:       TestNamespace,
		PVCName:         TestPVCName,
		WorkloadsStatus: workloads,
	}
	tc.copyCurrentToExpect()
	tc.pods = nil // pod has been deleted
	tc.expectVolume.Status.KubernetesStatus.LastPodRefAt = getTestNow()
	testCases["pod deletion done"] = tc

	// pv phase updated: bound -> failed
	tc = generateKubernetesTestCaseTemplate()
	tc.pv.Status.Phase = corev1.VolumeFailed
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		ws := longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		}
		workloads = append(workloads, ws)
	}
	tc.volume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:          TestPVName,
		PVStatus:        string(corev1.VolumeBound),
		Namespace:       TestNamespace,
		PVCName:         TestPVCName,
		WorkloadsStatus: workloads,
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.KubernetesStatus.PVStatus = string(corev1.VolumeFailed)
	tc.expectVolume.Status.KubernetesStatus.LastPVCRefAt = getTestNow()
	tc.expectVolume.Status.KubernetesStatus.LastPodRefAt = getTestNow()
	testCases["pv phase updated to 'failed'"] = tc

	// pv deleted
	tc = generateKubernetesTestCaseTemplate()
	tc.pv.Status.Phase = corev1.VolumeBound
	tc.pv.DeletionTimestamp = &deleteTime
	workloads = []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		ws := longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		}
		workloads = append(workloads, ws)
	}
	tc.volume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		Namespace:       TestNamespace,
		PVCName:         TestPVCName,
		WorkloadsStatus: workloads,
		LastPodRefAt:    "",
	}
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.KubernetesStatus.LastPVCRefAt = getTestNow()
	tc.expectVolume.Status.KubernetesStatus.LastPodRefAt = getTestNow()
	testCases["pv deleted"] = tc

	// unknown PV - no CSI
	tc = generateKubernetesTestCaseTemplate()
	tc.pv.Spec.CSI = nil
	tc.pvc = nil
	tc.pods = nil
	tc.copyCurrentToExpect()
	testCases["unknown pv - no CSI"] = tc

	// unknown PV - wrong CSI driver
	tc = generateKubernetesTestCaseTemplate()
	tc.pv.Spec.CSI.Driver = "random_csi_driver"
	tc.pvc = nil
	tc.pods = nil
	tc.copyCurrentToExpect()
	testCases["unknown pv - wrong CSI driver"] = tc

	s.runKubernetesTestCases(c, testCases)
}

func (s *TestSuite) runKubernetesTestCases(c *C, testCases map[string]*KubernetesTestCase) {
	for name, tc := range testCases {
		var err error
		fmt.Printf("testing %v\n", name)

		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()

		pvIndexer := informerFactories.KubeInformerFactory.Core().V1().PersistentVolumes().Informer().GetIndexer()
		pvcIndexer := informerFactories.KubeInformerFactory.Core().V1().PersistentVolumeClaims().Informer().GetIndexer()
		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

		kc, err := newTestKubernetesPVController(lhClient, kubeClient, extensionsClient, informerFactories)
		c.Assert(err, IsNil)

		// Need to create pv, pvc, pod and longhorn volume
		var v *longhorn.Volume
		if tc.volume != nil {
			v, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), tc.volume, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = vIndexer.Add(v)
			c.Assert(err, IsNil)
		}

		var pv *corev1.PersistentVolume
		if tc.pv != nil {
			pv, err = kubeClient.CoreV1().PersistentVolumes().Create(context.TODO(), tc.pv, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = pvIndexer.Add(pv)
			c.Assert(err, IsNil)
			if pv.DeletionTimestamp != nil {
				kc.enqueuePVDeletion(pv)
			}
		}

		if tc.pvc != nil {
			pvc, err := kubeClient.CoreV1().PersistentVolumeClaims(TestNamespace).Create(context.TODO(), tc.pvc, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			err = pvcIndexer.Add(pvc)
			c.Assert(err, IsNil)

		}

		if len(tc.pods) != 0 {
			for _, p := range tc.pods {
				p, err = kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), p, metav1.CreateOptions{})
				c.Assert(err, IsNil)
				err = pIndexer.Add(p)
				c.Assert(err, IsNil)
			}
		}

		if pv != nil {
			lhClient.ClearActions()
			err = kc.syncKubernetesStatus(getKey(pv, c))
			c.Assert(err, IsNil)
			c.Assert(countVolumeSpecUpdates(lhClient), Equals, tc.expectSpecUpdates, Commentf("case %v", name))
		}

		if tc.expectEvents != nil {
			reasons := []string{}
			for done := false; !done; {
				select {
				case event := <-kc.eventRecorder.(*record.FakeRecorder).Events:
					// The fake recorder formats an event as "<type> <reason> <message>".
					reasons = append(reasons, strings.Fields(event)[1])
				default:
					done = true
				}
			}
			c.Assert(reasons, DeepEquals, tc.expectEvents, Commentf("case %v", name))
		}

		if v != nil {
			retV, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), v.Name, metav1.GetOptions{})
			c.Assert(err, IsNil)
			c.Assert(retV.Spec, DeepEquals, tc.expectVolume.Spec, Commentf("case %v", name))
			sort.Slice(retV.Status.KubernetesStatus.WorkloadsStatus, func(i, j int) bool {
				return retV.Status.KubernetesStatus.WorkloadsStatus[i].PodName < retV.Status.KubernetesStatus.WorkloadsStatus[j].PodName
			})
			sort.Slice(tc.expectVolume.Status.KubernetesStatus.WorkloadsStatus, func(i, j int) bool {
				return tc.expectVolume.Status.KubernetesStatus.WorkloadsStatus[i].PodName < tc.expectVolume.Status.KubernetesStatus.WorkloadsStatus[j].PodName
			})
			c.Assert(retV.Status.KubernetesStatus, DeepEquals, tc.expectVolume.Status.KubernetesStatus)
		}

	}
}

// TestSyncKubernetesStatusIgnoresVolumeOwnerID verifies that the global manager
// reconciles a volume's KubernetesStatus regardless of which node owns the
// volume. The pre-split DaemonSet sharded this work with
// `volume.Status.OwnerID == controllerID`; in single-mode the global-manager
// leader is the only writer, so that guard is removed and ownership is
// irrelevant.
func (s *TestSuite) TestSyncKubernetesStatusIgnoresVolumeOwnerID(c *C) {
	testCases := map[string]*KubernetesTestCase{}

	tc := generateKubernetesTestCaseTemplate()
	// The volume is owned by an arbitrary node. With the old guard this
	// reconcile would early-return and leave KubernetesStatus empty; in
	// single-mode it must still be populated.
	tc.volume.Status.OwnerID = TestNode2
	tc.copyCurrentToExpect()
	tc.pv.Status.Phase = corev1.VolumeBound
	workloads := []longhorn.WorkloadStatus{}
	for _, p := range tc.pods {
		workloads = append(workloads, longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		})
	}
	tc.expectVolume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:          TestPVName,
		PVStatus:        string(corev1.VolumeBound),
		Namespace:       TestNamespace,
		PVCName:         TestPVCName,
		WorkloadsStatus: workloads,
	}
	testCases["volume owned by a different node"] = tc

	s.runKubernetesTestCases(c, testCases)
}

// TestCleanupForPVDeletionIgnoresVolumeOwnerID verifies that PV-deletion cleanup
// runs even when the volume is owned by another node. The old guard
// (`controllerID != volume.Status.OwnerID`) dropped the cache entry and
// returned "done" without doing the work; single-mode removes it so the leader
// always performs the real cleanup.
func (s *TestSuite) TestCleanupForPVDeletionIgnoresVolumeOwnerID(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	kc, err := newTestKubernetesPVController(lhClient, kubeClient, extensionsClient, informerFactories)
	c.Assert(err, IsNil)

	volume := newVolume(TestVolumeName, 2)
	volume.Status.OwnerID = TestNode2 // owned by an arbitrary node
	volume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:    TestPVName,
		PVStatus:  string(corev1.VolumeBound),
		Namespace: TestNamespace,
		PVCName:   TestPVCName,
	}
	v, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	c.Assert(vIndexer.Add(v), IsNil)

	// The PV is gone (deletion path); seed the cache as enqueuePVDeletion would.
	kc.pvToVolumeCache.Store(TestPVName, TestVolumeName)

	done, err := kc.cleanupForPVDeletion(TestPVName)
	c.Assert(err, IsNil)
	c.Assert(done, Equals, true)

	retV, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), TestVolumeName, metav1.GetOptions{})
	c.Assert(err, IsNil)
	// Real cleanup ran despite the foreign owner: PV ref cleared, LastPVCRefAt stamped.
	c.Assert(retV.Status.KubernetesStatus.PVName, Equals, "")
	c.Assert(retV.Status.KubernetesStatus.LastPVCRefAt, Equals, getTestNow())
	_, ok := kc.pvToVolumeCache.Load(TestPVName)
	c.Assert(ok, Equals, false)
}

// TestSyncKubernetesStatusIsIdempotent verifies that re-running the reconcile
// converges to the same KubernetesStatus. This underpins the transition-safety
// argument for the upgrade/rollback overlap window: the controller recomputes
// state from PV/PVC/Pod facts, so duplicate or stale-read-retried writes
// converge rather than oscillate.
func (s *TestSuite) TestSyncKubernetesStatusIsIdempotent(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

	vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
	pvIndexer := informerFactories.KubeInformerFactory.Core().V1().PersistentVolumes().Informer().GetIndexer()
	pvcIndexer := informerFactories.KubeInformerFactory.Core().V1().PersistentVolumeClaims().Informer().GetIndexer()
	pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

	kc, err := newTestKubernetesPVController(lhClient, kubeClient, extensionsClient, informerFactories)
	c.Assert(err, IsNil)

	volume := newVolume(TestVolumeName, 2)
	v, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), volume, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(vIndexer.Add(v), IsNil)

	pv := newPV()
	pv.Status.Phase = corev1.VolumeBound
	pvCreated, err := kubeClient.CoreV1().PersistentVolumes().Create(context.TODO(), pv, metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(pvIndexer.Add(pvCreated), IsNil)

	pvc, err := kubeClient.CoreV1().PersistentVolumeClaims(TestNamespace).Create(context.TODO(), newPVC(), metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(pvcIndexer.Add(pvc), IsNil)

	pod, err := kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), newPodWithPVC(TestPod1), metav1.CreateOptions{})
	c.Assert(err, IsNil)
	c.Assert(pIndexer.Add(pod), IsNil)

	key := getKey(pvCreated, c)

	c.Assert(kc.syncKubernetesStatus(key), IsNil)
	first, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), TestVolumeName, metav1.GetOptions{})
	c.Assert(err, IsNil)

	c.Assert(kc.syncKubernetesStatus(key), IsNil)
	second, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Get(context.TODO(), TestVolumeName, metav1.GetOptions{})
	c.Assert(err, IsNil)

	c.Assert(second.Status.KubernetesStatus, DeepEquals, first.Status.KubernetesStatus)
}

func newSpreadingPodWithPVC(podName string, terms ...corev1.PodAffinityTerm) *corev1.Pod {
	pod := newPodWithPVC(podName)
	pod.Labels = map[string]string{"app": "kafka"}
	pod.Spec.Affinity = &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: terms,
	}}
	return pod
}

func podAntiAffinityTerm(topologyKey, app string) corev1.PodAffinityTerm {
	return corev1.PodAffinityTerm{
		TopologyKey:   topologyKey,
		LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": app}},
	}
}

func kafkaFromPod(podName string, pending bool) *longhorn.InheritedVolumeAntiAffinity {
	return &longhorn.InheritedVolumeAntiAffinity{
		Pod: TestNamespace + "/" + podName,
		RequiredTerms: []longhorn.VolumeAntiAffinityTerm{{
			Namespaces:    []string{TestNamespace},
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kafka"}},
		}},
		PendingInheritance: pending,
	}
}

func boundKubernetesStatus(pods ...*corev1.Pod) longhorn.KubernetesStatus {
	workloads := []longhorn.WorkloadStatus{}
	for _, p := range pods {
		workloads = append(workloads, longhorn.WorkloadStatus{
			PodName:      p.Name,
			PodStatus:    string(p.Status.Phase),
			WorkloadName: TestWorkloadName,
			WorkloadType: TestWorkloadKind,
		})
	}
	return longhorn.KubernetesStatus{
		PVName:          TestPVName,
		PVStatus:        string(corev1.VolumeBound),
		Namespace:       TestNamespace,
		PVCName:         TestPVCName,
		WorkloadsStatus: workloads,
	}
}

// newVolumeAntiAffinityTestCase returns a case for a volume with the feature
// enabled and the given inherited terms, bound to a PV and used by the pods.
func newVolumeAntiAffinityTestCase(fromPod *longhorn.InheritedVolumeAntiAffinity, pods ...*corev1.Pod) *KubernetesTestCase {
	tc := generateKubernetesTestCaseTemplate()
	tc.volume.Spec.NumberOfReplicas = 1
	tc.volume.Spec.VolumeAntiAffinity = longhorn.VolumeAntiAffinityEnabled
	tc.volume.Spec.InheritedVolumeAntiAffinity = fromPod
	// Already in use by the PV, so the sync records no event of its own.
	tc.volume.Status.KubernetesStatus.PVName = TestPVName
	tc.pods = pods
	tc.copyCurrentToExpect()
	tc.expectVolume.Status.KubernetesStatus = boundKubernetesStatus(pods...)
	if len(pods) == 0 {
		tc.expectVolume.Status.KubernetesStatus.WorkloadsStatus = nil
	}
	tc.expectEvents = []string{}
	return tc
}

func (s *TestSuite) TestSyncInheritedVolumeAntiAffinity(c *C) {
	testCases := map[string]*KubernetesTestCase{}
	pending := &longhorn.InheritedVolumeAntiAffinity{PendingInheritance: true}
	spread := podAntiAffinityTerm(corev1.LabelHostname, "kafka")

	tc := newVolumeAntiAffinityTestCase(pending.DeepCopy(), newSpreadingPodWithPVC(TestPod1, spread))
	tc.expectVolume.Spec.InheritedVolumeAntiAffinity = kafkaFromPod(TestPod1, false)
	tc.expectSpecUpdates = 1
	testCases["terms are inherited and the hold is released in one update"] = tc

	tc = newVolumeAntiAffinityTestCase(pending.DeepCopy(), newPodWithPVC(TestPod1))
	tc.expectVolume.Spec.InheritedVolumeAntiAffinity = nil
	tc.expectSpecUpdates = 1
	testCases["the hold is released when the pod has no rule"] = tc

	tc = newVolumeAntiAffinityTestCase(pending.DeepCopy(),
		newSpreadingPodWithPVC(TestPod1, podAntiAffinityTerm(types.KubernetesTopologyZoneLabelKey, "kafka")))
	tc.expectVolume.Spec.InheritedVolumeAntiAffinity = nil
	tc.expectEvents = []string{constant.EventReasonVolumeAntiAffinityNotInherited}
	tc.expectSpecUpdates = 1
	testCases["a rule that is not inherited is reported"] = tc

	tc = newVolumeAntiAffinityTestCase(pending.DeepCopy(),
		newSpreadingPodWithPVC(TestPod1, spread, podAntiAffinityTerm(corev1.LabelHostname, "zookeeper")))
	tc.expectVolume.Spec.InheritedVolumeAntiAffinity = kafkaFromPod(TestPod1, false)
	tc.expectEvents = []string{constant.EventReasonVolumeAntiAffinityNotInherited}
	tc.expectSpecUpdates = 1
	testCases["the inherited rules are kept and the others are reported"] = tc

	zoneRule := podAntiAffinityTerm(types.KubernetesTopologyZoneLabelKey, "kafka")
	tc = newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false), newSpreadingPodWithPVC(TestPod1, spread, zoneRule))
	tc.expectEvents = []string{constant.EventReasonVolumeAntiAffinityNotInherited}
	testCases["a rule added to a recreated pod is reported although the terms stay"] = tc

	recreated := newSpreadingPodWithPVC(TestPod1, spread, zoneRule)
	tc = newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false), recreated)
	tc.volume.Status.KubernetesStatus = boundKubernetesStatus(recreated)
	testCases["a resync with the same pods reports nothing again"] = tc

	tc = newVolumeAntiAffinityTestCase(pending.DeepCopy())
	testCases["the hold stays until the pod is visible"] = tc

	tc = newVolumeAntiAffinityTestCase(pending.DeepCopy(),
		newSpreadingPodWithPVC(TestPod1, spread), newSpreadingPodWithPVC(TestPod2, spread))
	tc.expectVolume.Spec.InheritedVolumeAntiAffinity = nil
	tc.expectEvents = []string{constant.EventReasonVolumeAntiAffinityMultiplePods}
	tc.expectSpecUpdates = 1
	testCases["the hold is released without terms when several pods use the PVC"] = tc

	tc = newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false),
		newSpreadingPodWithPVC(TestPod1), newSpreadingPodWithPVC(TestPod2))
	tc.expectEvents = []string{constant.EventReasonVolumeAntiAffinityMultiplePods}
	testCases["the terms are kept when several pods use the PVC"] = tc

	tc = newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false),
		newSpreadingPodWithPVC(TestPod1), newSpreadingPodWithPVC(TestPod2))
	tc.volume.Status.KubernetesStatus = boundKubernetesStatus(tc.pods...)
	testCases["a resync with the same several pods reports nothing again"] = tc

	deleting := newSpreadingPodWithPVC(TestPod1)
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	completed := newSpreadingPodWithPVC(TestPod2)
	completed.Status.Phase = corev1.PodSucceeded
	tc = newVolumeAntiAffinityTestCase(pending.DeepCopy(), deleting, completed, newSpreadingPodWithPVC("test-pod-name-3", spread))
	tc.expectVolume.Spec.InheritedVolumeAntiAffinity = kafkaFromPod("test-pod-name-3", false)
	tc.expectSpecUpdates = 1
	testCases["pods that are being deleted or have completed are not sources"] = tc

	tc = newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false),
		newSpreadingPodWithPVC(TestPod1, podAntiAffinityTerm(corev1.LabelHostname, "kafka"), func() corev1.PodAffinityTerm {
			term := podAntiAffinityTerm(corev1.LabelHostname, "kafka")
			term.Namespaces = []string{TestNamespace, "stg"}
			return term
		}()))
	tc.expectVolume.Spec.InheritedVolumeAntiAffinity.RequiredTerms = append(tc.expectVolume.Spec.InheritedVolumeAntiAffinity.RequiredTerms,
		longhorn.VolumeAntiAffinityTerm{
			Namespaces:    []string{TestNamespace, "stg"},
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "kafka"}},
		})
	tc.expectSpecUpdates = 1
	testCases["changed rules replace the terms"] = tc

	tc = newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false), newPodWithPVC(TestPod1))
	tc.expectVolume.Spec.InheritedVolumeAntiAffinity = nil
	tc.expectSpecUpdates = 1
	testCases["the terms go away with the rules"] = tc

	tc = newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false))
	testCases["the terms stay while no pod uses the volume"] = tc

	sameTerm := kafkaFromPod(TestPod1, false)
	sameTerm.RequiredTerms[0].LabelSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{
		{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: []string{"kafka"}},
	}}
	tc = newVolumeAntiAffinityTestCase(sameTerm, newSpreadingPodWithPVC(TestPod1, spread))
	testCases["the same terms written differently are not rewritten"] = tc

	tc = newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false), newSpreadingPodWithPVC(TestPod1, spread))
	tc.volume.Spec.VolumeAntiAffinity = longhorn.VolumeAntiAffinityDisabled
	tc.expectVolume.Spec.VolumeAntiAffinity = longhorn.VolumeAntiAffinityDisabled
	tc.expectVolume.Spec.InheritedVolumeAntiAffinity = nil
	tc.expectSpecUpdates = 1
	testCases["disabling the feature removes the terms"] = tc

	tc = newVolumeAntiAffinityTestCase(pending.DeepCopy(), newSpreadingPodWithPVC(TestPod1, spread))
	tc.pv.Status.Phase = corev1.VolumeAvailable
	tc.pv.Spec.ClaimRef = nil
	tc.expectVolume.Status.KubernetesStatus = longhorn.KubernetesStatus{
		PVName:   TestPVName,
		PVStatus: string(corev1.VolumeAvailable),
	}
	testCases["the hold stays until the PV is bound"] = tc

	s.runKubernetesTestCases(c, testCases)
}

// TestSyncKubernetesStatusRequeuesOnConflict verifies that a conflict requeues
// only a volume whose inherited terms are to be written, through the rate
// limiter.
func (s *TestSuite) TestSyncKubernetesStatusRequeuesOnConflict(c *C) {
	spread := podAntiAffinityTerm(corev1.LabelHostname, "kafka")
	disabled := newVolumeAntiAffinityTestCase(nil, newPodWithPVC(TestPod1))
	disabled.volume.Spec.VolumeAntiAffinity = longhorn.VolumeAntiAffinityDisabled
	testCases := map[string]struct {
		tc            *KubernetesTestCase
		expectRequeue bool
	}{
		"a volume in the hold": {
			newVolumeAntiAffinityTestCase(&longhorn.InheritedVolumeAntiAffinity{PendingInheritance: true}, newSpreadingPodWithPVC(TestPod1, spread)),
			true,
		},
		"a volume whose pod has other rules now": {
			newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false), newSpreadingPodWithPVC(TestPod1, podAntiAffinityTerm(corev1.LabelHostname, "zookeeper"))),
			true,
		},
		"a volume whose terms stay": {
			newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false), newSpreadingPodWithPVC(TestPod1, spread)),
			false,
		},
		"a volume without the feature": {disabled, false},
	}
	for name, test := range testCases {
		c.Logf("testing %v", name)
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		vIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
		pvIndexer := informerFactories.KubeInformerFactory.Core().V1().PersistentVolumes().Informer().GetIndexer()
		pvcIndexer := informerFactories.KubeInformerFactory.Core().V1().PersistentVolumeClaims().Informer().GetIndexer()
		pIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()

		kc, err := newTestKubernetesPVController(lhClient, kubeClient, extensionsClient, informerFactories)
		c.Assert(err, IsNil)

		tc := test.tc
		tc.volume.Status.State = longhorn.VolumeStateAttached

		v, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), tc.volume, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(vIndexer.Add(v), IsNil)
		pv, err := kubeClient.CoreV1().PersistentVolumes().Create(context.TODO(), tc.pv, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(pvIndexer.Add(pv), IsNil)
		pvc, err := kubeClient.CoreV1().PersistentVolumeClaims(TestNamespace).Create(context.TODO(), tc.pvc, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(pvcIndexer.Add(pvc), IsNil)
		pod, err := kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), tc.pods[0], metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(pIndexer.Add(pod), IsNil)

		// Both the spec and the status update conflict.
		lhClient.PrependReactor("update", "volumes", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewConflict(longhorn.Resource("volumes"), v.Name, fmt.Errorf("the object has been modified"))
		})

		key := getKey(pv, c)
		c.Assert(kc.syncKubernetesStatus(key), IsNil)
		if !test.expectRequeue {
			c.Assert(kc.queue.NumRequeues(key), Equals, 0)
			c.Assert(kc.queue.Len(), Equals, 0)
			continue
		}
		c.Assert(kc.queue.NumRequeues(key), Equals, 1)
		// The rate limiter adds the key after a short delay.
		item, _ := kc.queue.Get()
		c.Assert(item, Equals, key)
		kc.queue.Done(item)
	}
}

// TestSyncKubernetesStatusRecordsEventsAfterWrites verifies that a sync whose
// status update conflicts records no volume anti-affinity event, so that the
// retry, which sees the pods as changed again, records it once.
func (s *TestSuite) TestSyncKubernetesStatusRecordsEventsAfterWrites(c *C) {
	spread := podAntiAffinityTerm(corev1.LabelHostname, "kafka")
	zoneRule := podAntiAffinityTerm(types.KubernetesTopologyZoneLabelKey, "kafka")
	testCases := map[string]struct {
		tc          *KubernetesTestCase
		expectEvent string
	}{
		"a rule that is not inherited": {
			newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false), newSpreadingPodWithPVC(TestPod1, spread, zoneRule)),
			constant.EventReasonVolumeAntiAffinityNotInherited,
		},
		"several pods using the PVC": {
			newVolumeAntiAffinityTestCase(kafkaFromPod(TestPod1, false), newSpreadingPodWithPVC(TestPod1), newSpreadingPodWithPVC(TestPod2)),
			constant.EventReasonVolumeAntiAffinityMultiplePods,
		},
	}
	for name, test := range testCases {
		c.Logf("testing %v", name)
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())

		kc, err := newTestKubernetesPVController(lhClient, kubeClient, extensionsClient, informerFactories)
		c.Assert(err, IsNil)

		tc := test.tc
		v, err := lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), tc.volume, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer().Add(v), IsNil)
		pv, err := kubeClient.CoreV1().PersistentVolumes().Create(context.TODO(), tc.pv, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(informerFactories.KubeInformerFactory.Core().V1().PersistentVolumes().Informer().GetIndexer().Add(pv), IsNil)
		pvc, err := kubeClient.CoreV1().PersistentVolumeClaims(TestNamespace).Create(context.TODO(), tc.pvc, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(informerFactories.KubeInformerFactory.Core().V1().PersistentVolumeClaims().Informer().GetIndexer().Add(pvc), IsNil)
		for _, p := range tc.pods {
			pod, err := kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(), p, metav1.CreateOptions{})
			c.Assert(err, IsNil)
			c.Assert(informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer().Add(pod), IsNil)
		}

		conflict := true
		lhClient.PrependReactor("update", "volumes", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if !conflict || action.GetSubresource() != "status" {
				return false, nil, nil
			}
			return true, nil, apierrors.NewConflict(longhorn.Resource("volumes"), v.Name, fmt.Errorf("the object has been modified"))
		})

		events := kc.eventRecorder.(*record.FakeRecorder).Events
		key := getKey(pv, c)
		c.Assert(kc.syncKubernetesStatus(key), IsNil)
		c.Assert(events, HasLen, 0, Commentf("case %v", name))

		conflict = false
		c.Assert(kc.syncKubernetesStatus(key), IsNil)
		c.Assert(events, HasLen, 1, Commentf("case %v", name))
		c.Assert(strings.Contains(<-events, test.expectEvent), Equals, true, Commentf("case %v", name))
	}
}

func countVolumeSpecUpdates(lhClient *lhfake.Clientset) int {
	count := 0
	for _, action := range lhClient.Actions() {
		if action.Matches("update", "volumes") && action.GetSubresource() == "" {
			count++
		}
	}
	return count
}
