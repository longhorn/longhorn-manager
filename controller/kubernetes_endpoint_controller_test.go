package controller

import (
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/types"
)

func TestSyncShareManagerUsesVolumeEndpointNetwork(t *testing.T) {
	const (
		podIP         = "10.42.0.175"
		networkStatus = `[
			{"name": "cbr0", "interface": "eth0", "ips": ["10.42.0.175"], "default": true},
			{"name": "kube-system/rwx-net-a", "interface": "lhnet2", "ips": ["192.168.1.175"]},
			{"name": "kube-system/rwx-net-b", "interface": "lhnet2", "ips": ["192.168.2.175"]}
		]`
	)

	testCases := []struct {
		name          string
		volumeNetwork string
		globalNetwork string
		// podNetwork is the network the pod was created with, in its networks annotation.
		podNetwork              string
		podNetworksAnnotation   string // raw override of the networks annotation
		podWithoutNetworkStatus bool
		volumeNotFound          bool
		expectedIP              string // empty means no address is written
	}{
		{
			name:          "volume network",
			volumeNetwork: "kube-system/rwx-net-a",
			podNetwork:    "kube-system/rwx-net-a",
			expectedIP:    "192.168.1.175",
		},
		{
			name:          "volume network over the global network",
			volumeNetwork: "kube-system/rwx-net-a",
			globalNetwork: "kube-system/rwx-net-b",
			podNetwork:    "kube-system/rwx-net-a",
			expectedIP:    "192.168.1.175",
		},
		{
			name:                    "volume network when the pod has no network status",
			volumeNetwork:           "kube-system/rwx-net-a",
			podNetwork:              "kube-system/rwx-net-a",
			podWithoutNetworkStatus: true,
		},
		{
			name:          "volume network not in the pod network status",
			volumeNetwork: "kube-system/rwx-net-c",
			podNetwork:    "kube-system/rwx-net-c",
		},
		{
			name:          "volume network when the pod has no networks annotation",
			volumeNetwork: "kube-system/rwx-net-a",
		},
		{
			name:                  "volume network when the pod networks annotation is malformed",
			volumeNetwork:         "kube-system/rwx-net-a",
			podNetworksAnnotation: "not-json",
		},
		{
			name:          "global network when the volume has none",
			globalNetwork: "kube-system/rwx-net-b",
			podNetwork:    "kube-system/rwx-net-b",
			expectedIP:    "192.168.2.175",
		},
		{
			name:          "global network changed while the pod is still on the previous network",
			globalNetwork: "kube-system/rwx-net-b",
			podNetwork:    "kube-system/rwx-net-a",
			expectedIP:    "192.168.1.175",
		},
		{
			name:          "global network set while the pod is still on the cluster network",
			globalNetwork: "kube-system/rwx-net-b",
			expectedIP:    podIP,
		},
		{
			name:                    "global network when the pod has no network status",
			globalNetwork:           "kube-system/rwx-net-b",
			podNetwork:              "kube-system/rwx-net-b",
			podWithoutNetworkStatus: true,
			expectedIP:              podIP,
		},
		{
			name:                    "network in the pod annotation but no network status when the volume is not found",
			globalNetwork:           "kube-system/rwx-net-b",
			podNetwork:              "kube-system/rwx-net-b",
			podWithoutNetworkStatus: true,
			volumeNotFound:          true,
		},
		{
			name:           "no network when the volume is not found",
			volumeNotFound: true,
			expectedIP:     podIP,
		},
		{
			name:       "no network",
			expectedIP: podIP,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ds, kubeClient, informerFactories := newEndpointNetworkTestDataStore(t, tc.volumeNetwork, tc.globalNetwork)
			if tc.volumeNotFound {
				volumeIndexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().Volumes().Informer().GetIndexer()
				volume, exists, err := volumeIndexer.GetByKey(TestNamespace + "/" + TestVolumeName)
				require.NoError(t, err)
				require.True(t, exists)
				require.NoError(t, volumeIndexer.Delete(volume))
			}
			kec, err := NewKubernetesEndpointController(logrus.StandardLogger(), ds, kubeClient, TestOwnerID1, TestNamespace)
			require.NoError(t, err)

			annotations := map[string]string{}
			if !tc.podWithoutNetworkStatus {
				annotations[string(types.CNIAnnotationNetworkStatus)] = networkStatus
			}
			if tc.podNetwork != "" {
				annotations[string(types.CNIAnnotationNetworks)] = types.CreateCniAnnotation(types.CniNetwork{
					Name:      tc.podNetwork,
					Interface: types.EndpointNetworkInterface,
				})
			}
			if tc.podNetworksAnnotation != "" {
				annotations[string(types.CNIAnnotationNetworks)] = tc.podNetworksAnnotation
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "share-manager-" + TestVolumeName,
					Namespace:   TestNamespace,
					Labels:      types.GetShareManagerInstanceLabel(TestVolumeName),
					Annotations: annotations,
				},
				Status: corev1.PodStatus{PodIP: podIP},
			}
			podIndexer := informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer()
			require.NoError(t, podIndexer.Add(pod))

			endpoint := &corev1.Endpoints{ // nolint: staticcheck
				ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName, Namespace: TestNamespace},
			}
			require.NoError(t, kec.syncShareManager(endpoint))

			if tc.expectedIP == "" {
				require.Empty(t, endpoint.Subsets)
				if tc.podNetwork == "" {
					// A pod without a usable networks annotation never gets an address.
					return
				}

				// The address is written once the pod has it.
				pod = pod.DeepCopy()
				pod.Annotations[string(types.CNIAnnotationNetworkStatus)] = `[
					{"name": "` + tc.podNetwork + `", "interface": "lhnet2", "ips": ["192.168.3.175"]}
				]`
				require.NoError(t, podIndexer.Update(pod))
				require.NoError(t, kec.syncShareManager(endpoint))
				tc.expectedIP = "192.168.3.175"
			}

			require.Len(t, endpoint.Subsets, 1)
			require.Len(t, endpoint.Subsets[0].Addresses, 1)
			require.Equal(t, tc.expectedIP, endpoint.Subsets[0].Addresses[0].IP)
		})
	}
}
