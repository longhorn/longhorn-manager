package setting

import (
	"testing"

	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

const settingValidatorTestNamespace = "longhorn-system"

// newSettingValidatorDataStoreWithFamily stores the preferred data engine IP
// family setting with the given value. An empty family stores no setting.
func newSettingValidatorDataStoreWithFamily(t *testing.T, volumeState longhorn.VolumeState, family string) *datastore.DataStore {
	t.Helper()
	namespace := settingValidatorTestNamespace
	objects := []runtime.Object{
		&longhorn.Volume{ObjectMeta: metav1.ObjectMeta{Name: "volume-1", Namespace: namespace}, Status: longhorn.VolumeStatus{State: volumeState}},
	}
	if family != "" {
		objects = append(objects, &longhorn.Setting{ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNamePreferredDataEngineIPFamily), Namespace: namespace}, Value: family})
	}
	lhClient := lhfake.NewClientset(objects...)
	kubeClient := fake.NewSimpleClientset()
	extensionsClient := apiextensionsfake.NewSimpleClientset()
	informerFactories := util.NewInformerFactories(namespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(namespace, lhClient, kubeClient, extensionsClient, informerFactories)
	stopCh := make(chan struct{})
	t.Cleanup(func() { close(stopCh) })
	informerFactories.Start(stopCh)
	require.True(t, cache.WaitForCacheSync(stopCh, ds.SettingInformer.HasSynced, ds.VolumeInformer.HasSynced))
	return ds
}

func newPreferredDataEngineIPFamilySetting(value string) *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNamePreferredDataEngineIPFamily), Namespace: settingValidatorTestNamespace},
		Value:      value,
	}
}

// The datastore tests own the detached-state matrix. These tests check that
// admission runs the validation, with raw values at the admission boundary.
func TestSettingValidatorCreate(t *testing.T) {
	for _, tc := range []struct {
		name        string
		volumeState longhorn.VolumeState
		value       string
		expectError string
	}{
		{name: "explicit family with an attached volume is rejected", volumeState: longhorn.VolumeStateAttached, value: "ipv6", expectError: "not detached"},
		{name: "padded family with a detached volume is allowed", volumeState: longhorn.VolumeStateDetached, value: " ipv6 "},
		{name: "invalid family is rejected", volumeState: longhorn.VolumeStateDetached, value: "ipv5", expectError: "not a valid choice"},
		{name: "upper case family is rejected", volumeState: longhorn.VolumeStateDetached, value: "IPv6", expectError: "not a valid choice"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			validator := NewValidator(newSettingValidatorDataStoreWithFamily(t, tc.volumeState, ""))
			err := validator.Create(nil, newPreferredDataEngineIPFamilySetting(tc.value))
			if tc.expectError != "" {
				require.ErrorContains(t, err, tc.expectError)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestSettingValidatorUpdate(t *testing.T) {
	for _, tc := range []struct {
		name        string
		volumeState longhorn.VolumeState
		stored      string
		value       string
		expectError string
	}{
		{name: "family change with an attached volume is rejected", volumeState: longhorn.VolumeStateAttached, stored: "ipv4", value: "ipv6", expectError: "not detached"},
		{name: "padded unchanged family with an attached volume is allowed", volumeState: longhorn.VolumeStateAttached, stored: "ipv6", value: " ipv6 "},
		{name: "invalid family is rejected", volumeState: longhorn.VolumeStateDetached, stored: "default", value: "ipv5", expectError: "not a valid choice"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			validator := NewValidator(newSettingValidatorDataStoreWithFamily(t, tc.volumeState, tc.stored))
			oldSetting := newPreferredDataEngineIPFamilySetting(tc.stored)
			newSetting := newPreferredDataEngineIPFamilySetting(tc.value)
			err := validator.Update(nil, oldSetting, newSetting)
			if tc.expectError != "" {
				require.ErrorContains(t, err, tc.expectError)
				return
			}
			require.NoError(t, err)
		})
	}
}
