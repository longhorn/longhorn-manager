package controller

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/kubernetes/pkg/controller"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	runtime "k8s.io/apimachinery/pkg/runtime"
	fake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func TestBackingImageDataSourceBackoffAdvancesOnlyWhenPodCreated(t *testing.T) {
	testCases := []struct {
		name            string
		podExists       bool
		expectedBackoff time.Duration
	}{
		{
			name:            "pod created",
			expectedBackoff: time.Minute,
		},
		{
			name:      "pod already exists but is not in the informer cache yet",
			podExists: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
			lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
			extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
			informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
			ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

			bc := &BackingImageDataSourceController{
				baseController: newBaseController("test-bids-backoff", logrus.StandardLogger()),
				namespace:      TestNamespace,
				controllerID:   TestNode1,
				bimImageName:   "longhorn-backing-image-manager:latest",
				kubeClient:     kubeClient,
				eventRecorder:  record.NewFakeRecorder(100),
				ds:             ds,
				backoff:        flowcontrol.NewBackOff(time.Minute, 5*time.Minute),
				lock:           &sync.RWMutex{},
				monitorMap:     map[string]chan struct{}{},
			}
			t.Cleanup(bc.queue.ShutDown)

			bi := &longhorn.BackingImage{
				ObjectMeta: metav1.ObjectMeta{Name: "bi", Namespace: TestNamespace},
				Status:     longhorn.BackingImageStatus{UUID: "bi-uuid"},
			}
			require.NoError(t, informerFactories.LhInformerFactory.Longhorn().V1beta2().BackingImages().Informer().GetIndexer().Add(bi))

			bids := &longhorn.BackingImageDataSource{
				ObjectMeta: metav1.ObjectMeta{Name: bi.Name, Namespace: TestNamespace},
				Spec: longhorn.BackingImageDataSourceSpec{
					NodeID:     TestNode1,
					UUID:       bi.Status.UUID,
					DiskUUID:   TestDiskID1,
					DiskPath:   TestDefaultDataPath,
					SourceType: longhorn.BackingImageDataSourceTypeDownload,
					Parameters: map[string]string{longhorn.DataSourceTypeDownloadParameterURL: "http://example.com/image"},
				},
				Status: longhorn.BackingImageDataSourceStatus{
					OwnerID:      TestNode1,
					CurrentState: longhorn.BackingImageStateFailed,
					Message:      "download failed",
				},
			}

			podName := types.GetBackingImageDataSourcePodName(bids.Name)
			if tc.podExists {
				_, err := kubeClient.CoreV1().Pods(TestNamespace).Create(context.TODO(),
					&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: TestNamespace}}, metav1.CreateOptions{})
				require.NoError(t, err)
			}

			require.NoError(t, bc.syncBackingImageDataSourcePod(bids))
			_, err := kubeClient.CoreV1().Pods(TestNamespace).Get(context.TODO(), podName, metav1.GetOptions{})
			require.NoError(t, err)
			require.Equal(t, tc.expectedBackoff, bc.backoff.Get(bids.Name))
		})
	}
}

// TestSyncBackingImageDataSourcePod checks that a backing
// image data source pod takes the preferred IP family when it is created. A
// change of the setting does not delete a running pod. The running pod keeps
// the address of its own family, so an active transfer can finish. The
// running pod has a primary IPv6 address, so only a selection by the family of
// the pod gives its IPv4 address.
func TestSyncBackingImageDataSourcePod(t *testing.T) {
	const (
		bimImage = "longhornio/backing-image-manager:test"
		podIPv4  = "192.0.2.10"
		podIPv6  = "2001:db8::10"
	)

	kubeClient := fake.NewSimpleClientset()
	lhClient := lhfake.NewClientset()
	extensionsClient := apiextensionsfake.NewSimpleClientset()
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	// The setting changed from ipv4 to ipv6 after the running pod was created.
	require.NoError(t, ds.SettingInformer.GetStore().Add(newSetting(string(types.SettingNamePreferredDataEngineIPFamily), types.DataEngineIPFamilyIPv6)))

	bc := &BackingImageDataSourceController{
		baseController: newBaseController("test", logrus.New()),
		namespace:      TestNamespace,
		bimImageName:   bimImage,
		ds:             ds,
		lock:           &sync.RWMutex{},
		monitorMap:     map[string]chan struct{}{},
		backoff:        flowcontrol.NewBackOff(time.Minute, time.Minute),
	}
	t.Cleanup(bc.queue.ShutDown)

	t.Run("running pod keeps its family", func(t *testing.T) {
		bids := &longhorn.BackingImageDataSource{
			ObjectMeta: metav1.ObjectMeta{Name: "bids-family-running", Namespace: TestNamespace},
			Spec: longhorn.BackingImageDataSourceSpec{
				NodeID:     "node-1",
				DiskUUID:   "disk-1",
				SourceType: longhorn.BackingImageDataSourceTypeUpload,
			},
			Status: longhorn.BackingImageDataSourceStatus{CurrentState: longhorn.BackingImageStateInProgress},
		}
		args := appendIPFamilyArgs([]string{"backing-image-manager", "--debug", "data-source"}, types.DataEngineIPFamilyIPv4)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      types.GetBackingImageDataSourcePodName(bids.Name),
				Namespace: TestNamespace,
				Labels: map[string]string{
					types.GetLonghornLabelComponentKey():                   types.LonghornLabelBackingImageDataSource,
					types.GetLonghornLabelKey(types.LonghornLabelDiskUUID): bids.Spec.DiskUUID,
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   bids.Spec.NodeID,
				Containers: []corev1.Container{{Name: BackingImageDataSourcePodContainerName, Image: bimImage, Command: args}},
			},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				PodIP:             podIPv6,
				PodIPs:            []corev1.PodIP{{IP: podIPv6}, {IP: podIPv4}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: BackingImageDataSourcePodContainerName, Ready: true}},
			},
		}
		_, err := kubeClient.CoreV1().Pods(TestNamespace).Create(t.Context(), pod, metav1.CreateOptions{})
		require.NoError(t, err)
		require.NoError(t, ds.PodInformer.GetStore().Add(pod))
		// The monitor already runs, so the sync does not start a new one.
		bc.monitorMap[bids.Name] = make(chan struct{})
		t.Cleanup(func() { bc.stopMonitoring(bids.Name) })

		require.NoError(t, bc.syncBackingImageDataSourcePod(bids))

		_, err = kubeClient.CoreV1().Pods(TestNamespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err, "a setting change must not delete a running backing image data source pod")
		require.Equal(t, podIPv4, bids.Status.IP, "the running pod must report the address of its own family")
		require.Equal(t, podIPv4, bids.Status.StorageIP, "without a storage network, the storage IP is the pod IP of the family")
		require.Equal(t, longhorn.BackingImageStateInProgress, bids.Status.CurrentState)
		require.True(t, bc.isMonitoring(bids.Name), "the monitor of the running pod must not stop")
	})

	t.Run("new pod takes the current family", func(t *testing.T) {
		bi := &longhorn.BackingImage{
			ObjectMeta: metav1.ObjectMeta{Name: "bids-family-new", Namespace: TestNamespace},
			Status:     longhorn.BackingImageStatus{UUID: "bi-uuid-new"},
		}
		require.NoError(t, ds.BackingImageInformer.GetStore().Add(bi))
		bids := &longhorn.BackingImageDataSource{
			ObjectMeta: metav1.ObjectMeta{Name: bi.Name, Namespace: TestNamespace},
			Spec: longhorn.BackingImageDataSourceSpec{
				NodeID:     "node-1",
				DiskUUID:   "disk-1",
				UUID:       bi.Status.UUID,
				SourceType: longhorn.BackingImageDataSourceTypeDownload,
			},
		}

		require.NoError(t, bc.syncBackingImageDataSourcePod(bids))

		pod, err := kubeClient.CoreV1().Pods(TestNamespace).Get(t.Context(), types.GetBackingImageDataSourcePodName(bids.Name), metav1.GetOptions{})
		require.NoError(t, err)
		require.Len(t, pod.Spec.Containers, 1)
		command := pod.Spec.Containers[0].Command
		require.Equal(t, []string{
			"backing-image-manager", "--debug", "data-source",
			"--listen", fmt.Sprintf("[::]:%d", engineapi.BackingImageDataSourceDefaultPort),
			"--sync-listen", fmt.Sprintf("[::]:%d", engineapi.BackingImageSyncServerDefaultPort),
		}, command[:7])
		index := slices.Index(command, "--ip-family")
		require.GreaterOrEqual(t, index, 0)
		require.Equal(t, types.DataEngineIPFamilyIPv6, command[index+1])
		require.Equal(t, -1, slices.Index(command[index+1:], "--ip-family"))
	})

	// The generated SSA schema does not support the status update of a
	// backing image data source, so the address error cases use the simple
	// fake clients.
	newSimpleClientController := func(t *testing.T) (*BackingImageDataSourceController, *fake.Clientset, *lhfake.Clientset) {
		kubeClient := fake.NewSimpleClientset()
		lhClient := lhfake.NewSimpleClientset() // nolint: staticcheck
		informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
		ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, apiextensionsfake.NewSimpleClientset(), informerFactories)
		bc := &BackingImageDataSourceController{
			baseController: newBaseController("test", logrus.New()),
			namespace:      TestNamespace,
			bimImageName:   bimImage,
			ds:             ds,
			lock:           &sync.RWMutex{},
			monitorMap:     map[string]chan struct{}{},
			backoff:        flowcontrol.NewBackOff(time.Minute, time.Minute),
		}
		t.Cleanup(bc.queue.ShutDown)
		return bc, kubeClient, lhClient
	}
	newAddressErrorDataSource := func(name string, state longhorn.BackingImageState) *longhorn.BackingImageDataSource {
		return &longhorn.BackingImageDataSource{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: TestNamespace},
			Spec: longhorn.BackingImageDataSourceSpec{
				NodeID:     "node-1",
				DiskUUID:   "disk-1",
				SourceType: longhorn.BackingImageDataSourceTypeUpload,
			},
			Status: longhorn.BackingImageDataSourceStatus{CurrentState: state, IP: podIPv4, StorageIP: podIPv4},
		}
	}
	// addAddressErrorPod adds a ready pod that started with ipv6, but has no
	// IPv6 address.
	addAddressErrorPod := func(t *testing.T, bc *BackingImageDataSourceController, kubeClient *fake.Clientset, bids *longhorn.BackingImageDataSource) *corev1.Pod {
		args := appendIPFamilyArgs([]string{"backing-image-manager", "--debug", "data-source"}, types.DataEngineIPFamilyIPv6)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      types.GetBackingImageDataSourcePodName(bids.Name),
				Namespace: TestNamespace,
				Labels:    map[string]string{types.GetLonghornLabelKey(types.LonghornLabelDiskUUID): bids.Spec.DiskUUID},
			},
			Spec: corev1.PodSpec{
				NodeName:   bids.Spec.NodeID,
				Containers: []corev1.Container{{Name: BackingImageDataSourcePodContainerName, Image: bimImage, Command: args}},
			},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				PodIP:             podIPv4,
				PodIPs:            []corev1.PodIP{{IP: podIPv4}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: BackingImageDataSourcePodContainerName, Ready: true}},
			},
		}
		_, err := kubeClient.CoreV1().Pods(TestNamespace).Create(t.Context(), pod, metav1.CreateOptions{})
		require.NoError(t, err)
		require.NoError(t, bc.ds.PodInformer.GetStore().Add(pod))
		return pod
	}

	t.Run("address error writes the cleared addresses one time", func(t *testing.T) {
		bc, kubeClient, lhClient := newSimpleClientController(t)
		bids := newAddressErrorDataSource("bids-family-error", longhorn.BackingImageStateInProgress)
		require.NoError(t, lhClient.Tracker().Add(bids.DeepCopy()))
		require.NoError(t, bc.ds.BackingImageDataSourceInformer.GetStore().Add(bids.DeepCopy()))
		pod := addAddressErrorPod(t, bc, kubeClient, bids)
		bc.monitorMap[bids.Name] = make(chan struct{})

		countStatusUpdates := func() int {
			updates := 0
			for _, action := range lhClient.Actions() {
				if action.GetVerb() == "update" && action.GetSubresource() == "status" && action.GetResource().Resource == "backingimagedatasources" {
					updates++
				}
			}
			return updates
		}
		err := bc.syncBackingImageDataSourcePod(bids.DeepCopy())
		require.ErrorContains(t, err, "cannot provide an address in family ipv6")
		require.Equal(t, 1, countStatusUpdates())
		require.False(t, bc.isMonitoring(bids.Name), "the monitor of the old address must stop")
		stored, err := lhClient.LonghornV1beta2().BackingImageDataSources(TestNamespace).Get(t.Context(), bids.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.Empty(t, stored.Status.IP)
		require.Empty(t, stored.Status.StorageIP)

		require.Error(t, bc.syncBackingImageDataSourcePod(stored))
		require.Equal(t, 1, countStatusUpdates(), "an unchanged status must not be written again")
		_, err = kubeClient.CoreV1().Pods(TestNamespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err, "an address error must not delete a running backing image data source pod")
	})

	t.Run("address error cleans up a failed data source", func(t *testing.T) {
		testCases := []struct {
			name           string
			state          longhorn.BackingImageState
			deleteErr      error
			wantErr        string
			wantPodDeleted bool
		}{
			{
				name:           "failed",
				state:          longhorn.BackingImageStateFailed,
				wantPodDeleted: true,
			},
			{
				name:           "failed and cleaned up",
				state:          longhorn.BackingImageStateFailedAndCleanUp,
				wantPodDeleted: true,
			},
			{
				name:      "pod deletion error clears the addresses",
				state:     longhorn.BackingImageStateFailed,
				deleteErr: fmt.Errorf("pod deletion failed"),
				wantErr:   "pod deletion failed",
			},
		}
		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				bc, kubeClient, lhClient := newSimpleClientController(t)
				bids := newAddressErrorDataSource("bids-family-error-failed", tc.state)
				require.NoError(t, lhClient.Tracker().Add(bids.DeepCopy()))
				require.NoError(t, bc.ds.BackingImageDataSourceInformer.GetStore().Add(bids.DeepCopy()))
				pod := addAddressErrorPod(t, bc, kubeClient, bids)
				if tc.deleteErr != nil {
					kubeClient.PrependReactor("delete", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
						return true, nil, tc.deleteErr
					})
				}
				bc.monitorMap[bids.Name] = make(chan struct{})

				err := bc.syncBackingImageDataSourcePod(bids)

				if tc.wantErr != "" {
					require.ErrorContains(t, err, tc.wantErr)
					require.ErrorContains(t, err, "cannot provide an address in family ipv6", "the address error must stay in the error")
				} else {
					require.NoError(t, err)
				}
				_, err = kubeClient.CoreV1().Pods(TestNamespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
				require.Equal(t, tc.wantPodDeleted, apierrors.IsNotFound(err), "pod deleted, get error: %v", err)
				require.False(t, bc.isMonitoring(bids.Name), "the monitor of a failed data source must stop")
				require.Empty(t, bids.Status.IP)
				require.Empty(t, bids.Status.StorageIP)
				require.Equal(t, tc.state, bids.Status.CurrentState)
				if tc.wantErr != "" {
					// On an error, the sync writes the cleared addresses itself.
					stored, err := lhClient.LonghornV1beta2().BackingImageDataSources(TestNamespace).Get(t.Context(), bids.Name, metav1.GetOptions{})
					require.NoError(t, err)
					require.Empty(t, stored.Status.IP)
					require.Empty(t, stored.Status.StorageIP)
				}
			})
		}
	})
}
