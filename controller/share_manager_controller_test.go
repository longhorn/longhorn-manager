package controller

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	. "gopkg.in/check.v1"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/utils/ptr"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func TestShareManagerController_splitFormatOptions(t *testing.T) {
	type args struct {
		sc *storagev1.StorageClass
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "mkfsParams with no mkfsParams",
			args: args{
				sc: &storagev1.StorageClass{},
			},
			want: nil,
		},
		{
			name: "mkfsParams with empty options",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "",
					},
				},
			},
			want: nil,
		},
		{
			name: "mkfsParams with multiple options",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "-O someopt -L label -n",
					},
				},
			},
			want: []string{"-O someopt", "-L label", "-n"},
		},
		{
			name: "mkfsParams with underscore options",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "-O someopt -label_value test -L label -n",
					},
				},
			},
			want: []string{"-O someopt", "-label_value test", "-L label", "-n"},
		},
		{
			name: "mkfsParams with quoted options",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "-O someopt -label_value \"test\" -L label -n",
					},
				},
			},
			want: []string{"-O someopt", "-label_value \"test\"", "-L label", "-n"},
		},
		{
			name: "mkfsParams with equal sign quoted options",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "-O someopt -label_value=\"test\" -L label -n",
					},
				},
			},
			want: []string{"-O someopt", "-label_value=\"test\"", "-L label", "-n"},
		},
		{
			name: "mkfsParams with equal sign quoted options with spaces",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "-O someopt -label_value=\"test label \" -L label -n",
					},
				},
			},
			want: []string{"-O someopt", "-label_value=\"test label \"", "-L label", "-n"},
		},
		{
			name: "mkfsParams with equal sign quoted options and different spacing",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "-n -O someopt -label_value=\"test\" -Llabel",
					},
				},
			},
			want: []string{"-n", "-O someopt", "-label_value=\"test\"", "-Llabel"},
		},
		{
			name: "mkfsParams with special characters in options",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "-I 256 -b 4096 -O ^metadata_csum,^64bit",
					},
				},
			},
			want: []string{"-I 256", "-b 4096", "-O ^metadata_csum,^64bit"},
		},
		{
			name: "mkfsParams with no spacing in options",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "-Osomeopt -Llabel",
					},
				},
			},
			want: []string{"-Osomeopt", "-Llabel"},
		},
		{
			name: "mkfsParams with different spacing between options",
			args: args{
				sc: &storagev1.StorageClass{
					Parameters: map[string]string{
						"mkfsParams": "-Osomeopt -L label",
					},
				},
			},
			want: []string{"-Osomeopt", "-L label"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &ShareManagerController{
				baseController: newBaseController("test-controller", logrus.StandardLogger()),
			}
			if got := c.splitFormatOptions(tt.args.sc); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("splitFormatOptions() = %v (len %d), want %v (len %d)",
					got, len(got), tt.want, len(tt.want))
			}
		})
	}
}

func TestSyncShareManagerCurrentImage(t *testing.T) {
	sm := &longhorn.ShareManager{
		Status: longhorn.ShareManagerStatus{
			CurrentImage: "previous-image",
		},
	}
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "sidecar",
					Image: "sidecar:latest",
				},
				{
					Name:  types.LonghornLabelShareManager,
					Image: "share-manager:image",
				},
			},
		},
	}

	syncShareManagerCurrentImage(sm, pod)
	if sm.Status.CurrentImage != "share-manager:image" {
		t.Fatalf("expected current image to be %q, got %q", "share-manager:image", sm.Status.CurrentImage)
	}

	sm.Status.CurrentImage = "should-be-cleared"
	syncShareManagerCurrentImage(sm, nil)
	if sm.Status.CurrentImage != "" {
		t.Fatalf("expected current image to be cleared when pod is nil, got %q", sm.Status.CurrentImage)
	}
}

// newEndpointNetworkTestDataStore returns a datastore that holds an RWX volume
// named TestVolumeName and the applied CNI network settings.
func newEndpointNetworkTestDataStore(t *testing.T, volumeNetwork, globalNetwork string) (*datastore.DataStore, *fake.Clientset, *util.InformerFactories) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
	lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	volume := newVolume(TestVolumeName, 1)
	volume.Namespace = TestNamespace
	volume.Spec.AccessMode = longhorn.AccessModeReadWriteMany
	volume.Spec.EndpointNetwork = volumeNetwork
	require.NoError(t, lhInformers.Volumes().Informer().GetIndexer().Add(volume))

	for name, value := range map[types.SettingName]string{
		types.SettingNameStorageNetwork:              "",
		types.SettingNameEndpointNetworkForRWXVolume: globalNetwork,
	} {
		setting := newSetting(string(name), value)
		setting.Namespace = TestNamespace
		setting.Status.Applied = true
		require.NoError(t, lhInformers.Settings().Informer().GetIndexer().Add(setting))
	}

	return ds, kubeClient, informerFactories
}

func TestShareManagerUsesVolumeEndpointNetwork(t *testing.T) {
	const (
		clusterIP     = "10.43.0.10"
		annotationFmt = `[{"namespace": "kube-system", "name": "%s", "interface": "lhnet2"}]`
	)

	testCases := []struct {
		name               string
		volumeNetwork      string
		globalNetwork      string
		expectedAnnotation string
	}{
		{
			name:               "volume network",
			volumeNetwork:      "kube-system/rwx-net-a",
			expectedAnnotation: fmt.Sprintf(annotationFmt, "rwx-net-a"),
		},
		{
			name:               "volume network over the global network",
			volumeNetwork:      "kube-system/rwx-net-a",
			globalNetwork:      "kube-system/rwx-net-b",
			expectedAnnotation: fmt.Sprintf(annotationFmt, "rwx-net-a"),
		},
		{
			name:               "global network when the volume has none",
			globalNetwork:      "kube-system/rwx-net-b",
			expectedAnnotation: fmt.Sprintf(annotationFmt, "rwx-net-b"),
		},
		{
			name: "no network",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ds, kubeClient, informerFactories := newEndpointNetworkTestDataStore(t, tc.volumeNetwork, tc.globalNetwork)
			smc, err := NewShareManagerController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, TestNamespace, TestOwnerID1, "")
			require.NoError(t, err)

			hasNetwork := tc.expectedAnnotation != ""
			sm := &longhorn.ShareManager{
				ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace},
				Status:     longhorn.ShareManagerStatus{State: longhorn.ShareManagerStateRunning},
			}

			// The pod joins the network.
			manifest := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{}}}
			require.NoError(t, smc.updateShareManagerPodManifestCNINetwork(manifest, TestVolumeName))
			require.Equal(t, tc.expectedAnnotation, manifest.Annotations[string(types.CNIAnnotationNetworks)])

			// The Service is headless only when there is a network.
			service, err := smc.createServiceManifest(sm)
			require.NoError(t, err)
			require.Equal(t, hasNetwork, service.Spec.ClusterIP == corev1.ClusterIPNone)

			// An existing Service with a cluster IP is the wrong kind when there is a network.
			existingService := &corev1.Service{
				ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace},
				Spec: corev1.ServiceSpec{
					ClusterIP:  clusterIP,
					IPFamilies: []corev1.IPFamily{corev1.IPv4Protocol},
				},
			}
			serviceIndexer := informerFactories.KubeNamespaceFilteredInformerFactory.Core().V1().Services().Informer().GetIndexer()
			require.NoError(t, serviceIndexer.Add(existingService))
			_, err = kubeClient.CoreV1().Services(TestNamespace).Create(t.Context(), existingService, metav1.CreateOptions{})
			require.NoError(t, err)
			canCleanup, err := smc.canCleanupService(TestVolumeName)
			require.NoError(t, err)
			require.Equal(t, hasNetwork, canCleanup)

			// The share endpoint is the Service DNS name only when there is a network.
			expectedEndpoint := fmt.Sprintf("nfs://%v/%v", clusterIP, TestVolumeName)
			if hasNetwork {
				expectedEndpoint = fmt.Sprintf("nfs://%v.%v.svc.cluster.local/%v", TestVolumeName, TestNamespace, TestVolumeName)
			}
			require.NoError(t, smc.syncShareManagerEndpoint(sm))
			require.Equal(t, expectedEndpoint, sm.Status.Endpoint)
			service, err = kubeClient.CoreV1().Services(TestNamespace).Get(t.Context(), TestVolumeName, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, ptr.To(corev1.IPFamilyPolicyPreferDualStack), service.Spec.IPFamilyPolicy)
		})
	}
}

func (s *TestSuite) TestSyncShareManagerVolumePodRecreateBackoff(c *C) {
	skipListerCheck := datastore.SkipListerCheck
	datastore.SkipListerCheck = true
	defer func() { datastore.SkipListerCheck = skipListerCheck }()

	testCases := []struct {
		name          string
		requiredByCSI bool
		faulted       bool
		state         longhorn.ShareManagerState
		expectedState longhorn.ShareManagerState
		expectBackoff bool
	}{
		{
			name:          "running share manager no longer required: regular stop clears the backoff",
			state:         longhorn.ShareManagerStateRunning,
			expectedState: longhorn.ShareManagerStateStopping,
			expectBackoff: false,
		},
		{
			name:          "failed share manager no longer required: the backoff is kept",
			state:         longhorn.ShareManagerStateError,
			expectedState: longhorn.ShareManagerStateStopping,
			expectBackoff: true,
		},
		{
			name:          "starting share manager no longer required: the backoff is kept",
			state:         longhorn.ShareManagerStateStarting,
			expectedState: longhorn.ShareManagerStateStopping,
			expectBackoff: true,
		},
		{
			name:          "running share manager of a faulted volume: the backoff is kept",
			requiredByCSI: true,
			faulted:       true,
			state:         longhorn.ShareManagerStateRunning,
			expectedState: longhorn.ShareManagerStateStopping,
			expectBackoff: true,
		},
		{
			name:          "failed share manager still required: restarting keeps the backoff",
			requiredByCSI: true,
			state:         longhorn.ShareManagerStateError,
			expectedState: longhorn.ShareManagerStateStarting,
			expectBackoff: true,
		},
	}

	for _, tc := range testCases {
		kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
		lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
		extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
		lhInformers := informerFactories.LhInformerFactory.Longhorn().V1beta2()
		ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

		smc, err := NewShareManagerController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, TestNamespace, TestOwnerID1, "")
		c.Assert(err, IsNil)

		node, err := lhClient.LonghornV1beta2().Nodes(TestNamespace).Create(context.TODO(),
			newNode(TestNode1, TestNamespace, true, longhorn.ConditionStatusTrue, ""), metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(lhInformers.Nodes().Informer().GetIndexer().Add(node), IsNil)

		v := newVolume(TestVolumeName, 1)
		v.Spec.AccessMode = longhorn.AccessModeReadWriteMany
		if tc.faulted {
			v.Status.Robustness = longhorn.VolumeRobustnessFaulted
		}
		v, err = lhClient.LonghornV1beta2().Volumes(TestNamespace).Create(context.TODO(), v, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(lhInformers.Volumes().Informer().GetIndexer().Add(v), IsNil)

		va := newVolumeAttachment(TestVolumeName)
		if tc.requiredByCSI {
			va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{
				"csi-ticket": {ID: "csi-ticket", Type: longhorn.AttacherTypeCSIAttacher, NodeID: TestNode1},
			}
		}
		va, err = lhClient.LonghornV1beta2().VolumeAttachments(TestNamespace).Create(context.TODO(), va, metav1.CreateOptions{})
		c.Assert(err, IsNil)
		c.Assert(lhInformers.VolumeAttachments().Informer().GetIndexer().Add(va), IsNil)

		sm := &longhorn.ShareManager{
			ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace},
			Status:     longhorn.ShareManagerStatus{OwnerID: TestOwnerID1, State: tc.state},
		}

		// a previous pod creation for this share manager started the backoff
		smc.backoff.Next(sm.Name, time.Now())

		err = smc.syncShareManagerVolume(sm)
		c.Assert(err, IsNil, Commentf(tc.name))
		c.Assert(sm.Status.State, Equals, tc.expectedState, Commentf(tc.name))
		c.Assert(smc.backoff.Get(sm.Name) > 0, Equals, tc.expectBackoff, Commentf(tc.name))
	}
}

func (s *TestSuite) TestEnqueueShareManagerForVolumeAttachment(c *C) {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	smc, err := NewShareManagerController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient, TestNamespace, TestOwnerID1, "")
	c.Assert(err, IsNil)

	newVA := func(tickets ...*longhorn.AttachmentTicket) *longhorn.VolumeAttachment {
		va := newVolumeAttachment(TestVolumeName)
		va.Spec.Volume = TestVolumeName
		va.Spec.AttachmentTickets = map[string]*longhorn.AttachmentTicket{}
		for _, t := range tickets {
			va.Spec.AttachmentTickets[t.ID] = t
		}
		return va
	}
	csi1 := &longhorn.AttachmentTicket{ID: "csi-1", Type: longhorn.AttacherTypeCSIAttacher, NodeID: TestNode1}
	csi2 := &longhorn.AttachmentTicket{ID: "csi-2", Type: longhorn.AttacherTypeCSIAttacher, NodeID: TestNode2}
	sm := &longhorn.AttachmentTicket{ID: "sm", Type: longhorn.AttacherTypeShareManagerController, NodeID: TestNode1}

	satisfied := newVA(csi1, sm)
	satisfied.Status.AttachmentTicketStatuses = map[string]*longhorn.AttachmentTicketStatus{"csi-1": {ID: "csi-1", Satisfied: true}}

	expectEnqueue := func(name string, expected bool) {
		c.Assert(smc.queue.Len(), Equals, map[bool]int{true: 1, false: 0}[expected], Commentf(name))
		if smc.queue.Len() == 1 {
			key, _ := smc.queue.Get()
			c.Assert(key, Equals, TestNamespace+"/"+TestVolumeName, Commentf(name))
			smc.queue.Forget(key)
			smc.queue.Done(key)
		}
	}

	smc.enqueueShareManagerForNewVolumeAttachment(newVA(csi1))
	expectEnqueue("new volume attachment with a CSI attacher ticket", true)

	smc.enqueueShareManagerForNewVolumeAttachment(newVA())
	expectEnqueue("new volume attachment without tickets", false)

	smc.enqueueShareManagerForUpdatedVolumeAttachment(newVA(), newVA(csi1))
	expectEnqueue("first CSI attacher ticket added", true)

	smc.enqueueShareManagerForUpdatedVolumeAttachment(newVA(sm), newVA(sm, csi1))
	expectEnqueue("first CSI attacher ticket added next to a share manager ticket", true)

	smc.enqueueShareManagerForUpdatedVolumeAttachment(newVA(csi1), newVA(csi1, csi2))
	expectEnqueue("second CSI attacher ticket added", false)

	smc.enqueueShareManagerForUpdatedVolumeAttachment(newVA(csi1), newVA())
	expectEnqueue("last CSI attacher ticket removed", false)

	smc.enqueueShareManagerForUpdatedVolumeAttachment(newVA(csi1, sm), satisfied)
	expectEnqueue("status update only", false)

	smc.enqueueShareManagerForUpdatedVolumeAttachment(newVA(), newVA(sm))
	expectEnqueue("share manager ticket added", false)
}

func TestReconcileShareManagerServiceIPFamilyPolicy(t *testing.T) {
	selectorService := func(policy *corev1.IPFamilyPolicy) *corev1.Service {
		return &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace, UID: "selector-service-uid"},
			Spec: corev1.ServiceSpec{
				Type:           corev1.ServiceTypeClusterIP,
				ClusterIP:      "10.43.0.10",
				ClusterIPs:     []string{"10.43.0.10"},
				IPFamilies:     []corev1.IPFamily{corev1.IPv4Protocol},
				IPFamilyPolicy: policy,
				Selector:       types.GetShareManagerInstanceLabel(TestVolumeName),
			},
		}
	}
	for _, tc := range []struct {
		name         string
		service      *corev1.Service
		expectUpdate bool
	}{
		{
			name:         "selector service with PreferDualStack is not updated",
			service:      selectorService(ptr.To(corev1.IPFamilyPolicyPreferDualStack)),
			expectUpdate: false,
		},
		{
			name:         "selector service with SingleStack is updated in place",
			service:      selectorService(ptr.To(corev1.IPFamilyPolicySingleStack)),
			expectUpdate: true,
		},
		{
			name:         "selector service without a policy is updated in place",
			service:      selectorService(nil),
			expectUpdate: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient := fake.NewSimpleClientset(tc.service.DeepCopy()) // nolint: staticcheck
			lhClient := lhfake.NewClientset()
			informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, 0)
			ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, apiextensionsfake.NewSimpleClientset(), informerFactories)
			smc := &ShareManagerController{ds: ds}
			kubeClient.ClearActions()
			input := tc.service.DeepCopy()

			reconciled, err := smc.reconcileShareManagerServiceIPFamilyPolicy(tc.service)
			require.NoError(t, err)
			require.Equal(t, input, tc.service, "the cached service must not change")

			updates := 0
			for _, action := range kubeClient.Actions() {
				if action.GetVerb() == "update" && action.GetResource().Resource == "services" {
					updates++
				}
			}
			if tc.expectUpdate {
				require.Equal(t, 1, updates)
			} else {
				require.Equal(t, 0, updates)
				require.Same(t, tc.service, reconciled)
			}
			stored, err := kubeClient.CoreV1().Services(TestNamespace).Get(t.Context(), TestVolumeName, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, corev1.IPFamilyPolicyPreferDualStack, *stored.Spec.IPFamilyPolicy)
			require.Equal(t, tc.service.UID, stored.UID)
			require.Equal(t, tc.service.Spec.ClusterIPs, stored.Spec.ClusterIPs)
			require.Equal(t, tc.service.Spec.ClusterIP, stored.Spec.ClusterIP)
		})
	}
}

func TestCreateServiceAndEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name            string
		endpointNetwork string
		expectHeadless  bool
	}{
		{name: "new selector service prefers dual stack", endpointNetwork: ""},
		{name: "new headless service prefers dual stack", endpointNetwork: "kube-system/rwx-net", expectHeadless: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds, kubeClient, _ := newEndpointNetworkTestDataStore(t, "", tc.endpointNetwork)
			smc := &ShareManagerController{baseController: newBaseController("test", logrus.New()), ds: ds, namespace: TestNamespace}
			t.Cleanup(smc.queue.ShutDown)
			sm := &longhorn.ShareManager{ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace}}

			require.NoError(t, smc.createServiceAndEndpoint(sm))

			stored, err := kubeClient.CoreV1().Services(TestNamespace).Get(t.Context(), TestVolumeName, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, corev1.IPFamilyPolicyPreferDualStack, *stored.Spec.IPFamilyPolicy)
			if tc.expectHeadless {
				require.Equal(t, corev1.ClusterIPNone, stored.Spec.ClusterIP)
				require.Empty(t, stored.Spec.Selector)
			} else {
				require.Equal(t, types.GetShareManagerInstanceLabel(TestVolumeName), stored.Spec.Selector)
			}
		})
	}
}
