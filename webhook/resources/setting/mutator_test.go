package setting

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// mutatedValue runs the mutator and returns the per-data-engine values it patches in.
func mutatedValue(t *testing.T, name types.SettingName, value string) map[longhorn.DataEngineType]string {
	t.Helper()
	patchOps, err := (&settingMutator{}).mutate(&longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(name)},
		Value:      value,
	})
	require.NoError(t, err)
	require.Len(t, patchOps, 1)

	var op struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value string `json:"value"`
	}
	require.NoError(t, json.Unmarshal([]byte(patchOps[0]), &op))
	require.Equal(t, "replace", op.Op)
	require.Equal(t, "/value", op.Path)

	values := map[longhorn.DataEngineType]string{}
	require.NoError(t, json.Unmarshal([]byte(op.Value), &values), "patched value %q is not JSON", op.Value)
	return values
}

func TestMutateDefaultDataPath(t *testing.T) {
	for _, tc := range []struct {
		name   string
		value  string
		wantV1 string
		wantV2 string
	}{
		{name: "legacy directory", value: "/mnt/disk", wantV1: "/mnt/disk"},
		{name: "legacy device path", value: "/dev/sdb", wantV2: "/dev/sdb"},
		{name: "legacy BDF address", value: "0000:00:1e.0", wantV2: "0000:00:1e.0"},
		{name: "legacy empty value keeps both paths empty", value: ""},
		{name: "JSON value is kept", value: `{"v1":"/mnt/disk","v2":"/dev/sdb"}`, wantV1: "/mnt/disk", wantV2: "/dev/sdb"},
		{name: "both empty is kept", value: `{"v1":"","v2":""}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, map[longhorn.DataEngineType]string{
				longhorn.DataEngineTypeV1: tc.wantV1,
				longhorn.DataEngineTypeV2: tc.wantV2,
			}, mutatedValue(t, types.SettingNameDefaultDataPath, tc.value))
		})
	}
}

// Other data-engine-specific settings keep broadcasting a single value to every data engine.
func TestMutateBroadcastsSingleValueForOtherSettings(t *testing.T) {
	require.Equal(t, map[longhorn.DataEngineType]string{
		longhorn.DataEngineTypeV1:    "20",
		longhorn.DataEngineTypeV2:    "20",
		longhorn.DataEngineTypeLocal: "20",
	}, mutatedValue(t, types.SettingNameGuaranteedInstanceManagerCPU, "20"))
}

// A plain default replica count must not reach the local data engine, whose
// value is pinned to 1 by the validator.
func TestMutateDefaultReplicaCountSingleValue(t *testing.T) {
	require.Equal(t, map[longhorn.DataEngineType]string{
		longhorn.DataEngineTypeV1:    "2",
		longhorn.DataEngineTypeV2:    "2",
		longhorn.DataEngineTypeLocal: "1",
	}, mutatedValue(t, types.SettingNameDefaultReplicaCount, "2"))
}

func TestMutateTrimsValue(t *testing.T) {
	patchOps, err := (&settingMutator{}).Create(nil, &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{Name: string(types.SettingNameDataPlaneIPFamily)},
		Value:      " ipv6 ",
	})
	require.NoError(t, err)
	require.Len(t, patchOps, 1)
	require.Contains(t, patchOps[0], `"value": "ipv6"`)
}
