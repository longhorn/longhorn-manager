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

func TestGetDataEngineIPFamilyFromPod(t *testing.T) {
	for _, tc := range []struct {
		name         string
		containers   []corev1.Container
		expectFamily string
		expectFound  bool
		expectError  bool
	}{
		{name: "no named container", containers: []corev1.Container{{Name: "sidecar", Args: []string{"--ip-family", "ipv6"}}}},
		{name: "no argument", containers: []corev1.Container{{Name: "instance-manager", Args: []string{"daemon"}}}, expectFound: true},
		{name: "split argument", containers: []corev1.Container{{Name: "instance-manager", Args: []string{"daemon", "--ip-family", "ipv6"}}}, expectFamily: "ipv6", expectFound: true},
		{name: "equals argument in command", containers: []corev1.Container{{Name: "instance-manager", Command: []string{"daemon", "--ip-family=ipv4"}}}, expectFamily: "ipv4", expectFound: true},
		{name: "invalid value", containers: []corev1.Container{{Name: "instance-manager", Args: []string{"--ip-family=invalid"}}}, expectFound: true, expectError: true},
		{name: "duplicate argument", containers: []corev1.Container{{Name: "instance-manager", Args: []string{"--ip-family", "ipv4", "--ip-family", "ipv6"}}}, expectFound: true, expectError: true},
		{name: "missing value", containers: []corev1.Container{{Name: "instance-manager", Args: []string{"--ip-family"}}}, expectFound: true, expectError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "instance-manager", Namespace: "longhorn-system"},
				Spec:       corev1.PodSpec{Containers: tc.containers},
			}
			family, found, err := GetDataEngineIPFamilyFromPod(pod, "instance-manager")
			require.Equal(t, tc.expectFound, found)
			require.Equal(t, tc.expectFamily, family)
			if tc.expectError {
				var invalidState *types.ErrorInvalidState
				require.ErrorAs(t, err, &invalidState)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestGetDataEngineIPFromPodByCNISetting(t *testing.T) {
	const storageStatus = `[{"name":"storage-net","interface":"lhnet1","ips":["2001:db8::20","192.0.2.10"]}]`
	for _, tc := range []struct {
		name        string
		nilPod      bool
		containers  []corev1.Container
		expectIP    string
		expectError bool
	}{
		{name: "nil pod fails", nilPod: true, expectError: true},
		{name: "container without family uses the sorted legacy selection", containers: []corev1.Container{{Name: "instance-manager"}}, expectIP: "192.0.2.10"},
		{name: "pod without the container uses the sorted legacy selection", containers: []corev1.Container{{Name: "sidecar", Args: []string{"--ip-family", "ipv6"}}}, expectIP: "192.0.2.10"},
		{name: "ipv6 argument selects the storage IPv6", containers: []corev1.Container{{Name: "instance-manager", Args: []string{"--ip-family", "ipv6"}}}, expectIP: "2001:db8::20"},
		{name: "invalid argument fails", containers: []corev1.Container{{Name: "instance-manager", Args: []string{"--ip-family=invalid"}}}, expectError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := newDataEngineIPTestDataStore(t, "storage-net")
			var pod *corev1.Pod
			if !tc.nilPod {
				pod = newDataEngineIPTestPod("192.0.2.20", nil, storageStatus)
				pod.Spec.Containers = tc.containers
			}
			address, err := ds.GetDataEngineIPFromPodByCNISetting(pod, types.SettingNameStorageNetwork)
			if tc.expectError {
				var invalidState *types.ErrorInvalidState
				require.ErrorAs(t, err, &invalidState)
				require.Empty(t, address)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectIP, address)
		})
	}
}

func TestGetDataEngineIPFromPodForIPFamily(t *testing.T) {
	for _, tc := range []struct {
		name        string
		family      string
		primary     string
		podIPs      []string
		expectIP    string
		expectError string
	}{
		{name: "empty family gives the primary IP", primary: "2001:db8::10", podIPs: []string{"2001:db8::10", "192.0.2.10"}, expectIP: "2001:db8::10"},
		{name: "default gives the primary IP", family: "default", primary: "2001:db8::10", podIPs: []string{"2001:db8::10", "192.0.2.10"}, expectIP: "2001:db8::10"},
		{name: "ipv4 gives the secondary IPv4", family: "ipv4", primary: "2001:db8::10", podIPs: []string{"2001:db8::10", "192.0.2.10"}, expectIP: "192.0.2.10"},
		{name: "ipv6 without PodIPs uses a matching primary IP", family: "ipv6", primary: "2001:db8::10", expectIP: "2001:db8::10"},
		{name: "ipv6 skips a link-local IP", family: "ipv6", primary: "192.0.2.10", podIPs: []string{"192.0.2.10", "fe80::1"}, expectError: "cannot provide an address in family ipv6"},
		{name: "ipv6 without an IPv6 IP fails", family: "ipv6", primary: "192.0.2.10", podIPs: []string{"192.0.2.10"}, expectError: "cannot provide an address in family ipv6"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := newDataEngineIPTestDataStore(t, types.CniNetworkNone)
			pod := newDataEngineIPTestPod(tc.primary, tc.podIPs, "")
			address, err := ds.GetDataEngineIPFromPodForIPFamily(pod, tc.family)
			if tc.expectError != "" {
				require.ErrorContains(t, err, tc.expectError)
				var invalidState *types.ErrorInvalidState
				require.ErrorAs(t, err, &invalidState)
				require.Empty(t, address)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectIP, address)
		})
	}
}

func TestGetDataEngineIPFromPodByCNISettingForIPFamily(t *testing.T) {
	const (
		storageStatus  = `[{"name":"storage-net","interface":"lhnet1","ips":["192.0.2.20","2001:db8:1::20"]}]`
		ipv4OnlyStatus = `[{"name":"storage-net","interface":"lhnet1","ips":["192.0.2.20"]}]`
		unusableStatus = `[{"name":"storage-net","interface":"lhnet1","ips":["fe80::1","::1"]}]`
		otherStatus    = `[{"name":"other-net","interface":"lhnet1","ips":["2001:db8:1::20"]}]`
	)
	for _, tc := range []struct {
		name        string
		family      string
		network     string
		primary     string
		podIPs      []string
		cniStatus   string
		expectIP    string
		expectError string
	}{
		{name: "ipv6 without a storage network gives the secondary pod IPv6", family: "ipv6", network: types.CniNetworkNone, primary: "192.0.2.10", podIPs: []string{"192.0.2.10", "2001:db8::10"}, expectIP: "2001:db8::10"},
		{name: "ipv6 without a storage network and without a pod IPv6 fails", family: "ipv6", network: types.CniNetworkNone, primary: "192.0.2.10", podIPs: []string{"192.0.2.10"}, expectError: "pod longhorn-system/test-pod cannot provide an address in family ipv6"},
		{name: "ipv6 gives the storage IPv6", family: "ipv6", network: "storage-net", primary: "192.0.2.10", cniStatus: storageStatus, expectIP: "2001:db8:1::20"},
		{name: "ipv4 gives the storage IPv4", family: "ipv4", network: "storage-net", primary: "2001:db8::10", cniStatus: storageStatus, expectIP: "192.0.2.20"},
		{name: "ipv6 does not use a matching pod IP if the storage network has no IPv6", family: "ipv6", network: "storage-net", primary: "2001:db8::10", cniStatus: ipv4OnlyStatus, expectError: "storage network storage-net cannot provide an address in family ipv6"},
		{name: "ipv6 rejects unusable storage IPs", family: "ipv6", network: "storage-net", primary: "192.0.2.10", cniStatus: unusableStatus, expectError: "storage network storage-net cannot provide an address in family ipv6"},
		{name: "ipv6 fails without the CNI network status", family: "ipv6", network: "storage-net", primary: "2001:db8::10", expectError: "storage network storage-net cannot provide an address in family ipv6 for pod longhorn-system/test-pod: missing CNI network status annotation"},
		{name: "ipv6 fails if the storage network is not in the CNI network status", family: "ipv6", network: "storage-net", primary: "2001:db8::10", cniStatus: otherStatus, expectError: "storage network storage-net cannot provide an address in family ipv6 for pod longhorn-system/test-pod: network storage-net not found in CNI network status"},
		{name: "ipv6 fails if the CNI network status is not valid JSON", family: "ipv6", network: "storage-net", primary: "2001:db8::10", cniStatus: "not-json", expectError: "storage network storage-net cannot provide an address in family ipv6 for pod longhorn-system/test-pod: invalid character"},
		{name: "default without the CNI network status falls back to the pod IP", family: "default", network: "storage-net", primary: "2001:db8::10", expectIP: "2001:db8::10"},
		{name: "empty family uses the sorted legacy storage IP", network: "storage-net", primary: "192.0.2.10", cniStatus: storageStatus, expectIP: "192.0.2.20"},
		{name: "invalid family fails", family: "IPv6", network: "storage-net", primary: "192.0.2.10", cniStatus: storageStatus, expectError: `invalid data engine IP family "IPv6"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := newDataEngineIPTestDataStore(t, tc.network)
			pod := newDataEngineIPTestPod(tc.primary, tc.podIPs, tc.cniStatus)
			address, err := ds.GetDataEngineIPFromPodByCNISettingForIPFamily(pod, types.SettingNameStorageNetwork, tc.family)
			if tc.expectError != "" {
				require.ErrorContains(t, err, tc.expectError)
				require.Empty(t, address)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectIP, address)
		})
	}
}

func newDataEngineIPTestDataStore(t *testing.T, storageNetwork string) *DataStore {
	t.Helper()
	const namespace = "longhorn-system"
	kubeClient := fake.NewSimpleClientset()
	lhClient := lhfake.NewClientset()
	factories := util.NewInformerFactories(namespace, kubeClient, lhClient, 0)
	ds := NewDataStoreForGlobal(namespace, lhClient, kubeClient, apiextensionsfake.NewSimpleClientset(), factories)
	require.NoError(t, ds.SettingInformer.GetStore().Add(&longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameStorageNetwork), Namespace: namespace},
		Value:      storageNetwork,
	}))
	return ds
}

func newDataEngineIPTestPod(primary string, podIPs []string, cniStatus string) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "longhorn-system"},
		Status:     corev1.PodStatus{PodIP: primary},
	}
	for _, ip := range podIPs {
		pod.Status.PodIPs = append(pod.Status.PodIPs, corev1.PodIP{IP: ip})
	}
	if cniStatus != "" {
		pod.Annotations = map[string]string{string(types.CNIAnnotationNetworkStatus): cniStatus}
	}
	return pod
}
