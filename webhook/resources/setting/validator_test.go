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

func newSettingValidatorDataStore(t *testing.T, volumeState longhorn.VolumeState) *datastore.DataStore {
	t.Helper()
	return newSettingValidatorDataStoreWithFamily(t, volumeState, types.DataEngineIPFamilyDefault)
}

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

func settingUpdate(value string) (*longhorn.Setting, *longhorn.Setting) {
	oldSetting := &longhorn.Setting{ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNamePreferredDataEngineIPFamily)}, Value: types.DataEngineIPFamilyDefault}
	newSetting := oldSetting.DeepCopy()
	newSetting.Value = value
	return oldSetting, newSetting
}

func newPreferredDataEngineIPFamilySetting(value string) *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNamePreferredDataEngineIPFamily), Namespace: settingValidatorTestNamespace},
		Value:      value,
	}
}

func TestSettingValidatorCreate(t *testing.T) {
	t.Run("explicit IP family requires detached volumes", func(t *testing.T) {
		for _, family := range []string{types.DataEngineIPFamilyIPv4, types.DataEngineIPFamilyIPv6} {
			t.Run(family, func(t *testing.T) {
				validator := NewValidator(newSettingValidatorDataStoreWithFamily(t, longhorn.VolumeStateAttached, ""))
				err := validator.Create(nil, newPreferredDataEngineIPFamilySetting(family))
				require.ErrorContains(t, err, "not detached")
			})
		}
	})
	t.Run("explicit IP family allows detached volumes", func(t *testing.T) {
		validator := NewValidator(newSettingValidatorDataStoreWithFamily(t, longhorn.VolumeStateDetached, ""))
		require.NoError(t, validator.Create(nil, newPreferredDataEngineIPFamilySetting(types.DataEngineIPFamilyIPv6)))
	})
	t.Run("default IP family allows attached volumes", func(t *testing.T) {
		validator := NewValidator(newSettingValidatorDataStoreWithFamily(t, longhorn.VolumeStateAttached, ""))
		require.NoError(t, validator.Create(nil, newPreferredDataEngineIPFamilySetting(types.DataEngineIPFamilyDefault)))
	})
}

func TestSettingValidatorUpdate(t *testing.T) {
	t.Run("IP family change requires detached volumes", func(t *testing.T) {
		for _, state := range []longhorn.VolumeState{
			longhorn.VolumeStateAttached,
			longhorn.VolumeStateDetaching,
		} {
			t.Run(string(state), func(t *testing.T) {
				oldSetting, newSetting := settingUpdate(types.DataEngineIPFamilyIPv4)
				validator := NewValidator(newSettingValidatorDataStore(t, state))
				require.Error(t, validator.Update(nil, oldSetting, newSetting))
			})
		}
	})
	t.Run("IP family change allows detached volumes", func(t *testing.T) {
		oldSetting, newSetting := settingUpdate(types.DataEngineIPFamilyIPv4)
		validator := NewValidator(newSettingValidatorDataStore(t, longhorn.VolumeStateDetached))
		require.NoError(t, validator.Update(nil, oldSetting, newSetting))
	})
	t.Run("unchanged default IP family allows a status update with an attached volume", func(t *testing.T) {
		oldSetting, newSetting := settingUpdate(types.DataEngineIPFamilyDefault)
		newSetting.Status = longhorn.SettingStatus{Applied: true}
		validator := NewValidator(newSettingValidatorDataStore(t, longhorn.VolumeStateAttached))
		require.NoError(t, validator.Update(nil, oldSetting, newSetting))
	})
	t.Run("unchanged explicit IP family allows an update with an attached volume", func(t *testing.T) {
		oldSetting := newPreferredDataEngineIPFamilySetting(types.DataEngineIPFamilyIPv6)
		newSetting := oldSetting.DeepCopy()
		newSetting.Status = longhorn.SettingStatus{Applied: true}
		validator := NewValidator(newSettingValidatorDataStoreWithFamily(t, longhorn.VolumeStateAttached, types.DataEngineIPFamilyIPv6))
		require.NoError(t, validator.Update(nil, oldSetting, newSetting))
	})
	t.Run("change between explicit IP families requires detached volumes", func(t *testing.T) {
		oldSetting := newPreferredDataEngineIPFamilySetting(types.DataEngineIPFamilyIPv4)
		newSetting := oldSetting.DeepCopy()
		newSetting.Value = types.DataEngineIPFamilyIPv6
		validator := NewValidator(newSettingValidatorDataStoreWithFamily(t, longhorn.VolumeStateAttached, types.DataEngineIPFamilyIPv4))
		require.ErrorContains(t, validator.Update(nil, oldSetting, newSetting), "not detached")
	})
}
