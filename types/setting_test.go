package types

import (
	"testing"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// A stored value persisted before a data engine key was added to the setting
// definition (e.g. across an upgrade) must fall back to the definition
// default for the missing key instead of failing lookups.
func TestParseDataEngineSpecificSettingWithDefaultsFillsMissingKeys(t *testing.T) {
	definition, ok := GetSettingDefinition(SettingNameGuaranteedInstanceManagerCPU)
	if !ok {
		t.Fatal("setting definition not found")
	}

	values, err := ParseDataEngineSpecificSettingWithDefaults(definition, `{"v1":"20","v2":"20"}`)
	if err != nil {
		t.Fatalf("ParseDataEngineSpecificSettingWithDefaults failed: %v", err)
	}

	if values[longhorn.DataEngineTypeV1] != float64(20) || values[longhorn.DataEngineTypeV2] != float64(20) {
		t.Fatalf("stored values must win over defaults: %v", values)
	}
	if values[longhorn.DataEngineTypeLocal] != float64(1) {
		t.Fatalf("missing local key must fall back to the definition default, got %v", values)
	}
}

// The plain parser must stay strict so validation can still reject a value
// that does not carry every data engine key of the definition.
func TestParseDataEngineSpecificSettingKeepsMissingKeysAbsent(t *testing.T) {
	definition, ok := GetSettingDefinition(SettingNameGuaranteedInstanceManagerCPU)
	if !ok {
		t.Fatal("setting definition not found")
	}

	values, err := ParseDataEngineSpecificSetting(definition, `{"v1":"20"}`)
	if err != nil {
		t.Fatalf("ParseDataEngineSpecificSetting failed: %v", err)
	}

	if len(values) != 1 {
		t.Fatalf("a partial value must parse to only the keys it carries, got %v", values)
	}
	if _, ok := values[longhorn.DataEngineTypeLocal]; ok {
		t.Fatalf("the strict parser must not fill missing keys, got %v", values)
	}
}

// A user-submitted value missing a data engine key must still fail
// validation, as it did before the defaults fill existed.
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

	if err := validateSettingInt(intDefinition, `{"v1":"3","v2":"3"}`); err == nil {
		t.Fatal("a value missing the local key must be rejected")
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
	if _, err := ParseDataEngineSpecificSettingWithDefaults(definition, `null`); err == nil {
		t.Fatal("a null JSON value must be rejected")
	}
}
