package setting

import (
	"encoding/json"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"

	admissionregv1 "k8s.io/api/admissionregistration/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/webhook/admission"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	werror "github.com/longhorn/longhorn-manager/webhook/error"
)

type settingMutator struct {
	admission.DefaultMutator
	ds *datastore.DataStore
}

func NewMutator(ds *datastore.DataStore) admission.Mutator {
	return &settingMutator{ds: ds}
}

func (s *settingMutator) Resource() admission.Resource {
	return admission.Resource{
		Name:       "settings",
		Scope:      admissionregv1.NamespacedScope,
		APIGroup:   longhorn.SchemeGroupVersion.Group,
		APIVersion: longhorn.SchemeGroupVersion.Version,
		ObjectType: &longhorn.Setting{},
		OperationTypes: []admissionregv1.OperationType{
			admissionregv1.Create,
			admissionregv1.Update,
		},
	}
}

func (s *settingMutator) Create(request *admission.Request, newObj runtime.Object) (admission.PatchOps, error) {
	return s.mutate(newObj)
}

func (s *settingMutator) Update(request *admission.Request, oldObj runtime.Object, newObj runtime.Object) (admission.PatchOps, error) {
	return s.mutate(newObj)
}

// mutate contains functionality shared by Create and Update.
func (s *settingMutator) mutate(newObj runtime.Object) (admission.PatchOps, error) {
	setting, ok := newObj.(*longhorn.Setting)
	if !ok {
		return nil, werror.NewInvalidError(fmt.Sprintf("newObj %v is not a *longhorn.Setting", newObj), "")
	}

	definition, isExist := types.GetSettingDefinition(types.SettingName(setting.Name))
	if !isExist {
		return nil, werror.NewInvalidError(fmt.Sprintf("setting %s does not exist", setting.Name), "metadata.name")
	}

	preparedValue, err := types.PrepareSettingValue(types.SettingName(setting.Name), setting.Value)
	if err != nil {
		return nil, werror.NewInvalidError(fmt.Sprintf("failed to convert legacy value for setting %s: %v", setting.Name, err), "value")
	}

	value, err := datastore.GetSettingValidValue(definition, preparedValue)
	if err != nil {
		return nil, werror.NewInvalidError(fmt.Sprintf("failed to get valid value for setting %s: %v", setting.Name, err), "value")
	}

	value, err = datastore.NormalizeSettingValue(types.SettingName(setting.Name), value)
	if err != nil {
		return nil, werror.NewInvalidError(fmt.Sprintf("failed to normalize value for setting %s: %v", setting.Name, err), "value")
	}

	var patchOps admission.PatchOps

	patchOps = append(patchOps, fmt.Sprintf(`{"op": "replace", "path": "/value", "value": %q}`, value))

	// Node group overrides are normalized like the value (a plain value of a data-engine-specific
	// setting becomes a JSON map, a CPU mask becomes hexadecimal). Overrides of a setting that is
	// not node specific are left alone and rejected by the validator.
	if len(setting.NodeGroupOverrides) > 0 && definition.NodeSpecific {
		normalizedOverrides := make(map[string]string, len(setting.NodeGroupOverrides))
		for group, override := range setting.NodeGroupOverrides {
			normalized, err := datastore.GetSettingValidValue(definition, override)
			if err != nil {
				return nil, werror.NewInvalidError(fmt.Sprintf("failed to get valid node group %q override for setting %s: %v", group, setting.Name, err), "nodeGroupOverrides")
			}
			normalized, err = datastore.NormalizeSettingValue(types.SettingName(setting.Name), normalized)
			if err != nil {
				return nil, werror.NewInvalidError(fmt.Sprintf("failed to normalize node group %q override for setting %s: %v", group, setting.Name, err), "nodeGroupOverrides")
			}
			normalizedOverrides[group] = normalized
		}
		overridesBytes, err := json.Marshal(normalizedOverrides)
		if err != nil {
			return nil, werror.NewInvalidError(fmt.Sprintf("failed to marshal node group overrides for setting %s: %v", setting.Name, err), "nodeGroupOverrides")
		}
		patchOps = append(patchOps, fmt.Sprintf(`{"op": "replace", "path": "/nodeGroupOverrides", "value": %s}`, string(overridesBytes)))
	}

	return patchOps, nil
}
