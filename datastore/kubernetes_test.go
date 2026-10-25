package datastore

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func TestNewPVCManifestForVolume(t *testing.T) {
	tests := map[string]struct {
		volume             *longhorn.Volume
		expectedAccessMode corev1.PersistentVolumeAccessMode
	}{
		"read write once": {
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					Size:       1024 * 1024 * 1024, // 1Gi
					AccessMode: longhorn.AccessModeReadWriteOnce,
				},
			},
			expectedAccessMode: corev1.ReadWriteOnce,
		},
		"read write many": {
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					Size:       1024 * 1024 * 1024, // 1Gi
					AccessMode: longhorn.AccessModeReadWriteMany,
				},
			},
			expectedAccessMode: corev1.ReadWriteMany,
		},
		"read write once pod": {
			volume: &longhorn.Volume{
				Spec: longhorn.VolumeSpec{
					Size:       1024 * 1024 * 1024, // 1Gi
					AccessMode: longhorn.AccessModeReadWriteOncePod,
				},
			},
			expectedAccessMode: corev1.ReadWriteOncePod,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			pvc := NewPVCManifestForVolume(tc.volume, "pv-name", "default", "pvc-name", "longhorn")
			require.NotNil(t, pvc)
			assert.Equal(t, []corev1.PersistentVolumeAccessMode{tc.expectedAccessMode}, pvc.Spec.AccessModes)
		})
	}
}

func TestNewPVManifestForVolumeAttributesAndAccessModes(t *testing.T) {
	newVolume := func(mode longhorn.AccessMode, migratable, encrypted bool, replicas, srt int, diskSel, nodeSel []string) *longhorn.Volume {
		return &longhorn.Volume{
			Spec: longhorn.VolumeSpec{
				Size:                2 * 1024 * 1024 * 1024, // 2Gi
				AccessMode:          mode,
				Migratable:          migratable,
				Encrypted:           encrypted,
				NumberOfReplicas:    replicas,
				StaleReplicaTimeout: srt,
				DiskSelector:        diskSel,
				NodeSelector:        nodeSel,
			},
		}
	}

	t.Run("rwop volume manifest attributes", func(t *testing.T) {
		v := newVolume(longhorn.AccessModeReadWriteOncePod, false, true, 3, 2880, []string{"ssd"}, []string{"fast"})
		pv := NewPVManifestForVolume(v, "pv-rwop", "longhorn", "ext4")
		require.NotNil(t, pv)
		assert.Equal(t, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOncePod}, pv.Spec.AccessModes)
		attrs := pv.Spec.CSI.VolumeAttributes
		require.NotNil(t, attrs)
		assert.Equal(t, "ssd", attrs["diskSelector"])
		assert.Equal(t, "fast", attrs["nodeSelector"])
		assert.Equal(t, "3", attrs["numberOfReplicas"])
		assert.Equal(t, "2880", attrs["staleReplicaTimeout"])
		assert.Equal(t, "true", attrs["encrypted"])
		_, hasMigratable := attrs["migratable"]
		assert.False(t, hasMigratable)
	})

	t.Run("rwx volume manifest attributes", func(t *testing.T) {
		v := newVolume(longhorn.AccessModeReadWriteMany, true, false, 2, 1440, []string{"nvme", "hot"}, []string{"zone-a"})
		pv := NewPVManifestForVolume(v, "pv-rwx", "longhorn", "ext4")
		require.NotNil(t, pv)
		assert.Equal(t, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}, pv.Spec.AccessModes)
		attrs := pv.Spec.CSI.VolumeAttributes
		require.NotNil(t, attrs)
		assert.Equal(t, "nvme,hot", attrs["diskSelector"])
		assert.Equal(t, "zone-a", attrs["nodeSelector"])
		assert.Equal(t, "2", attrs["numberOfReplicas"])
		assert.Equal(t, "1440", attrs["staleReplicaTimeout"])
		assert.Equal(t, "true", attrs["migratable"])
		_, hasEncrypted := attrs["encrypted"]
		assert.False(t, hasEncrypted)
	})
}

func TestLeaseInformerIsNamespaceScoped(t *testing.T) {
	const longhornNamespace = "longhorn-system"

	shareManagerLease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "test-volume", Namespace: longhornNamespace},
	}
	// kubelet renews one of these per node every 10 seconds, so caching them
	// costs watch traffic for objects no Lease read path ever asks for.
	kubeNodeLease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "test-node", Namespace: "kube-node-lease"},
	}

	kubeClient := fake.NewSimpleClientset(shareManagerLease, kubeNodeLease) // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                                 // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset()              // nolint: staticcheck

	informerFactories := util.NewInformerFactories(longhornNamespace, kubeClient, lhClient, 0)
	ds := NewDataStoreForGlobal(longhornNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	stopCh := make(chan struct{})
	defer close(stopCh)
	informerFactories.Start(stopCh)
	require.True(t, cache.WaitForCacheSync(stopCh, ds.cacheSyncs...))

	// A cluster-scoped List goes to the whole cache, not just s.namespace, so it
	// reports what the informer actually watches.
	cached, err := ds.leaseLister.List(labels.Everything())
	require.NoError(t, err)
	require.Len(t, cached, 1)
	assert.Equal(t, longhornNamespace, cached[0].Namespace)
	assert.Equal(t, shareManagerLease.Name, cached[0].Name)
}

func TestGetPrimaryDataEngineIP(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{
				string(types.CNIAnnotationNetworkStatus): `[{"name":"pod-net","interface":"eth0","ips":["10.0.0.2"]},{"name":"storage-net","interface":"lhnet1","ips":["2001:db8::20","2001:db8::21"]}]`,
			},
		},
		Status: corev1.PodStatus{PodIP: "10.0.0.2"},
	}
	require.Equal(t, "10.0.0.2", getPrimaryDataEngineIP(pod))

	pod.Annotations = nil
	require.Equal(t, "10.0.0.2", getPrimaryDataEngineIP(pod))
}

func TestIsDataEngineIPFamily(t *testing.T) {
	require.True(t, isDataEngineIPFamily("192.0.2.10", types.DataEngineIPFamilyIPv4))
	require.True(t, isDataEngineIPFamily("2001:db8::10", types.DataEngineIPFamilyIPv6))
	require.False(t, isDataEngineIPFamily("127.0.0.1", types.DataEngineIPFamilyIPv4))
	require.False(t, isDataEngineIPFamily("fe80::1", types.DataEngineIPFamilyIPv6))
	require.False(t, isDataEngineIPFamily("2001:db8::10", types.DataEngineIPFamilyIPv4))
}

func TestGetDataEngineIPFromPodByCNISetting(t *testing.T) {
	t.Run("rejects invalid family arguments", func(t *testing.T) {
		const namespace = "longhorn-system"
		kubeClient := fake.NewSimpleClientset()
		lhClient := lhfake.NewClientset()
		factories := util.NewInformerFactories(namespace, kubeClient, lhClient, 0)
		ds := NewDataStoreForGlobal(namespace, lhClient, kubeClient, apiextensionsfake.NewSimpleClientset(), factories)
		require.NoError(t, ds.SettingInformer.GetStore().Add(&longhorn.Setting{
			ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameStorageNetwork), Namespace: namespace},
			Value:      types.CniNetworkNone,
		}))
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "instance-manager", Namespace: namespace},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "instance-manager"}}},
			Status:     corev1.PodStatus{PodIP: "192.0.2.10"},
		}
		address, err := ds.GetDataEngineIPFromPodByCNISetting(pod, types.SettingNameStorageNetwork)
		require.NoError(t, err)
		require.Equal(t, pod.Status.PodIP, address)
		for _, args := range [][]string{
			{"--ip-family=invalid"},
			{"--ip-family", "ipv4", "--ip-family", "ipv6"},
			{"--ip-family"},
		} {
			pod.Spec.Containers[0].Args = args
			address, err = ds.GetDataEngineIPFromPodByCNISetting(pod, types.SettingNameStorageNetwork)
			var invalidState *types.ErrorInvalidState
			require.ErrorAs(t, err, &invalidState, "args: %v", args)
			require.Empty(t, address)
		}
	})
	t.Run("preserves the legacy default selection", func(t *testing.T) {
		const namespace = "longhorn-system"
		kubeClient := fake.NewSimpleClientset()
		lhClient := lhfake.NewClientset()
		factories := util.NewInformerFactories(namespace, kubeClient, lhClient, 0)
		ds := NewDataStoreForGlobal(namespace, lhClient, kubeClient, apiextensionsfake.NewSimpleClientset(), factories)
		require.NoError(t, ds.SettingInformer.GetStore().Add(&longhorn.Setting{
			ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameStorageNetwork), Namespace: namespace},
			Value:      "storage-net",
		}))
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "instance-manager",
				Namespace: namespace,
				Annotations: map[string]string{
					string(types.CNIAnnotationNetworkStatus): `[{"name":"storage-net","interface":"lhnet1","ips":["2001:db8::20","192.0.2.10"]}]`,
				},
			},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "instance-manager"}}},
			Status: corev1.PodStatus{PodIP: "192.0.2.20"},
		}

		address, err := ds.GetDataEngineIPFromPodByCNISetting(pod, types.SettingNameStorageNetwork)
		require.NoError(t, err)
		require.Equal(t, "192.0.2.10", address)
	})
}

func TestGetDataEngineIPFromPodByCNISettingForContainer(t *testing.T) {
	for _, containerName := range []string{"instance-manager", "backing-image-manager", "backing-image-data-source"} {
		for _, tc := range []struct {
			name       string
			family     string
			network    string
			podIPs     []corev1.PodIP
			storageIPs string
			wantIP     string
			wantError  string
		}{
			{name: "secondary pod IPv6", family: "ipv6", podIPs: []corev1.PodIP{{IP: "192.0.2.10"}, {IP: "2001:db8::10"}}, wantIP: "2001:db8::10"},
			{name: "missing pod IPv6", family: "ipv6", wantError: "cannot provide an address in family ipv6"},
			{name: "storage IPv6", family: "ipv6", network: "storage-net", storageIPs: `["192.0.2.20","2001:db8:1::20"]`, wantIP: "2001:db8:1::20"},
			{name: "storage IPv4", family: "ipv4", network: "storage-net", storageIPs: `["2001:db8:1::20","192.0.2.20"]`, wantIP: "192.0.2.20"},
			{name: "opposite storage with matching pod", family: "ipv6", network: "storage-net", storageIPs: `["192.0.2.20"]`, podIPs: []corev1.PodIP{{IP: "2001:db8::10"}}, wantError: "storage network storage-net cannot provide an address in family ipv6"},
			{name: "unusable storage", family: "ipv6", network: "storage-net", storageIPs: `["fe80::1","::1"]`, wantError: "storage network storage-net cannot provide an address in family ipv6"},
			{name: "default primary", wantIP: "192.0.2.10"},
		} {
			t.Run(containerName+"/"+tc.name, func(t *testing.T) {
				const namespace = "longhorn-system"
				kubeClient := fake.NewSimpleClientset()
				lhClient := lhfake.NewClientset()
				factories := util.NewInformerFactories(namespace, kubeClient, lhClient, 0)
				ds := NewDataStoreForGlobal(namespace, lhClient, kubeClient, apiextensionsfake.NewSimpleClientset(), factories)
				setting := &longhorn.Setting{Value: tc.network}
				setting.Name = string(types.SettingNameStorageNetwork)
				setting.Namespace = namespace
				require.NoError(t, ds.SettingInformer.GetStore().Add(setting))
				pod := &corev1.Pod{}
				pod.Name = "test-pod"
				pod.Namespace = namespace
				pod.Spec.Containers = []corev1.Container{{Name: containerName}}
				if tc.family != "" {
					pod.Spec.Containers[0].Args = []string{"--ip-family", tc.family}
				}
				pod.Status.PodIP = "192.0.2.10"
				pod.Status.PodIPs = tc.podIPs
				if tc.network != "" {
					pod.Annotations = map[string]string{string(types.CNIAnnotationNetworkStatus): `[{"name":"storage-net","interface":"lhnet1","ips":` + tc.storageIPs + `}]`}
				}
				address, err := ds.GetDataEngineIPFromPodByCNISettingForContainer(pod, types.SettingNameStorageNetwork, containerName)
				if tc.wantError != "" {
					require.ErrorContains(t, err, tc.wantError)
					require.Empty(t, address)
					var invalidState *types.ErrorInvalidState
					require.ErrorAs(t, err, &invalidState)
				} else {
					require.NoError(t, err)
					require.Equal(t, tc.wantIP, address)
				}
			})
		}
	}
}
