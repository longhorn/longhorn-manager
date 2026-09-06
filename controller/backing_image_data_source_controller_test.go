package controller

import (
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/util/flowcontrol"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8scontroller "k8s.io/kubernetes/pkg/controller"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

// TestSyncBackingImageDataSourcePod checks that a backing
// image data source pod takes the preferred IP family when it is created. A
// change of the setting does not delete a running pod. The running pod keeps
// the address of its own family, so an active transfer can finish.
func TestSyncBackingImageDataSourcePod(t *testing.T) {
	const (
		bimImage = "longhornio/backing-image-manager:test"
		podIPv4  = "192.0.2.10"
		podIPv6  = "2001:db8::10"
	)

	kubeClient := kubefake.NewSimpleClientset()
	lhClient := lhfake.NewClientset()
	extensionsClient := apiextensionsfake.NewSimpleClientset()
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, k8scontroller.NoResyncPeriodFunc())
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	// The setting changed from ipv4 to ipv6 after the running pod was created.
	require.NoError(t, ds.SettingInformer.GetStore().Add(newSetting(string(types.SettingNamePreferredDataEngineIPFamily), types.DataEngineIPFamilyIPv6)))

	controller := &BackingImageDataSourceController{
		baseController: newBaseController("test", logrus.New()),
		namespace:      TestNamespace,
		bimImageName:   bimImage,
		ds:             ds,
		lock:           &sync.RWMutex{},
		monitorMap:     map[string]chan struct{}{},
		backoff:        flowcontrol.NewBackOff(time.Minute, time.Minute),
	}
	t.Cleanup(controller.queue.ShutDown)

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
		args := appendBackingImageIPFamilyArgs([]string{"backing-image-manager", "--debug", "data-source"}, types.DataEngineIPFamilyIPv4)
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
				PodIP:             podIPv4,
				PodIPs:            []corev1.PodIP{{IP: podIPv4}, {IP: podIPv6}},
				ContainerStatuses: []corev1.ContainerStatus{{Name: BackingImageDataSourcePodContainerName, Ready: true}},
			},
		}
		_, err := kubeClient.CoreV1().Pods(TestNamespace).Create(t.Context(), pod, metav1.CreateOptions{})
		require.NoError(t, err)
		require.NoError(t, ds.PodInformer.GetStore().Add(pod))
		// The monitor already runs, so the sync does not start a new one.
		controller.monitorMap[bids.Name] = make(chan struct{})
		t.Cleanup(func() { controller.stopMonitoring(bids.Name) })

		require.NoError(t, controller.syncBackingImageDataSourcePod(bids))

		_, err = kubeClient.CoreV1().Pods(TestNamespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err, "a setting change must not delete a running backing image data source pod")
		require.Equal(t, podIPv4, bids.Status.IP, "the running pod must report the address of its own family")
		require.Equal(t, longhorn.BackingImageStateInProgress, bids.Status.CurrentState)
		require.True(t, controller.isMonitoring(bids.Name), "the monitor of the running pod must not stop")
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

		require.NoError(t, controller.syncBackingImageDataSourcePod(bids))

		pod, err := kubeClient.CoreV1().Pods(TestNamespace).Get(t.Context(), types.GetBackingImageDataSourcePodName(bids.Name), metav1.GetOptions{})
		require.NoError(t, err)
		require.Len(t, pod.Spec.Containers, 1)
		command := pod.Spec.Containers[0].Command
		family, specified, valid := types.ParseDataEngineIPFamilyArgs(command)
		require.True(t, valid)
		require.True(t, specified)
		require.Equal(t, types.DataEngineIPFamilyIPv6, family)
		require.True(t, isBackingImagePodIPFamilySynced(pod, BackingImageDataSourcePodContainerName, types.DataEngineIPFamilyIPv6))
	})
}
