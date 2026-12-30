package types

import (
	"testing"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// The plain parser stays strict for the v1 and v2 keys, so validation can
// still reject a partial value, but it fills a missing local key from the
// definition default: values stored or templated before the local data engine
// existed carry only the v1 and v2 keys and must stay valid.
func TestParseDataEngineSpecificSettingFillsOnlyTheLocalKey(t *testing.T) {
	definition, ok := GetSettingDefinition(SettingNameGuaranteedInstanceManagerCPU)
	if !ok {
		t.Fatal("setting definition not found")
	}

	values, err := ParseDataEngineSpecificSetting(definition, `{"v1":"20"}`)
	if err != nil {
		t.Fatalf("ParseDataEngineSpecificSetting failed: %v", err)
	}

	if _, ok := values[longhorn.DataEngineTypeV2]; ok {
		t.Fatalf("the strict parser must not fill a missing v2 key, got %v", values)
	}
	if _, ok := values[longhorn.DataEngineTypeLocal]; !ok {
		t.Fatalf("a missing local key must be filled from the default, got %v", values)
	}
}

// A user-submitted value missing a v1 or v2 key must still fail validation,
// while a value from before the local data engine existed must stay valid.
func TestValidateDataEngineSpecificSettingRejectsPartialValue(t *testing.T) {
	definition, ok := GetSettingDefinition(SettingNameGuaranteedInstanceManagerCPU)
	if !ok {
		t.Fatal("setting definition not found")
	}

	if err := validateSettingFloat(definition, `{"v1":"20"}`); err == nil {
		t.Fatal("a value missing data engine keys must be rejected")
	}

	intDefinition, ok := GetSettingDefinition(SettingNameDefaultReplicaCount)
	if !ok {
		t.Fatal("setting definition not found")
	}

	if err := validateSettingInt(intDefinition, `{"v1":"3","v2":"3"}`); err != nil {
		t.Fatalf("a value from before the local key existed must stay valid: %v", err)
	}
	if err := validateSettingInt(intDefinition, `{"v1":"3"}`); err == nil {
		t.Fatal("a value missing the v2 key must be rejected")
	}
	if err := validateSettingInt(intDefinition, `{"v1":"3","v2":"3","local":"1"}`); err != nil {
		t.Fatalf("a complete value must pass: %v", err)
	}
}

// IsJSONFormat accepts "null", which unmarshals into a nil map; filling the
// defaults into it would panic, so the value must be rejected instead.
func TestParseDataEngineSpecificSettingRejectsNull(t *testing.T) {
	definition, ok := GetSettingDefinition(SettingNameGuaranteedInstanceManagerCPU)
	if !ok {
		t.Fatal("setting definition not found")
	}

	if _, err := ParseDataEngineSpecificSetting(definition, `null`); err == nil {
		t.Fatal("a null JSON value must be rejected")
	}
}

// Local volumes always have exactly one replica, so the local value is pinned
// to 1 while a plain count stays valid for the other data engines.
func TestValidateDefaultReplicaCountPinsLocal(t *testing.T) {
	for _, tc := range []struct {
		value   string
		wantErr bool
	}{
		{value: `{"v1":"3","v2":"2","local":"1"}`},
		{value: `{"v1":"3","v2":"2"}`},
		{value: "2"},
		{value: `{"v1":"3","v2":"3","local":"2"}`, wantErr: true},
		{value: `{"v1":"3","v2":"3","local":"0"}`, wantErr: true},
		{value: "21", wantErr: true},
		{value: "abc", wantErr: true},
	} {
		if err := ValidateSetting(string(SettingNameDefaultReplicaCount), tc.value); (err != nil) != tc.wantErr {
			t.Errorf("ValidateSetting(%q) error = %v, wantErr %v", tc.value, err, tc.wantErr)
		}
	}
}
