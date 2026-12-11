package csi

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/utils/ptr"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	deploymentTestNamespace      = "longhorn-system"
	deploymentTestServiceAccount = "longhorn-service-account"
	deploymentTestKubeletRootDir = "/var/lib/kubelet"
)

func controllerSidecarDeployments() []struct {
	name       string
	deployment *appsv1.Deployment
} {
	return []struct {
		name       string
		deployment *appsv1.Deployment
	}{
		{
			name: types.CSIAttacherName,
			deployment: NewAttacherDeployment(deploymentTestNamespace, deploymentTestServiceAccount, "csi-attacher:test", deploymentTestKubeletRootDir, 3, CSIPodAntiAffinityPresetSoft,
				nil, "", "", "", corev1.PullIfNotPresent, nil, nil).deployment,
		},
		{
			name: types.CSIProvisionerName,
			deployment: NewProvisionerDeployment(deploymentTestNamespace, deploymentTestServiceAccount, "csi-provisioner:test", deploymentTestKubeletRootDir, 3, CSIPodAntiAffinityPresetSoft,
				nil, "", "", "", corev1.PullIfNotPresent, nil, nil).deployment,
		},
		{
			name: types.CSIResizerName,
			deployment: NewResizerDeployment(deploymentTestNamespace, deploymentTestServiceAccount, "csi-resizer:test", deploymentTestKubeletRootDir, 3, CSIPodAntiAffinityPresetSoft,
				nil, "", "", "", corev1.PullIfNotPresent, nil, nil).deployment,
		},
		{
			name: types.CSISnapshotterName,
			deployment: NewSnapshotterDeployment(deploymentTestNamespace, deploymentTestServiceAccount, "csi-snapshotter:test", deploymentTestKubeletRootDir, 3, CSIPodAntiAffinityPresetSoft,
				nil, "", "", "", corev1.PullIfNotPresent, nil, nil, false).deployment,
		},
	}
}

func TestControllerSidecarDeploymentsRunAsNonRoot(t *testing.T) {
	for _, test := range controllerSidecarDeployments() {
		t.Run(test.name, func(t *testing.T) {
			podSpec := test.deployment.Spec.Template.Spec

			assert.Equal(t, &corev1.PodSecurityContext{
				RunAsNonRoot:   ptr.To(true),
				RunAsUser:      ptr.To[int64](CSISidecarUserID),
				RunAsGroup:     ptr.To[int64](CSISidecarGroupID),
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			}, podSpec.SecurityContext)

			require.Len(t, podSpec.Containers, 1)
			assert.Equal(t, &corev1.SecurityContext{
				AllowPrivilegeEscalation: ptr.To(false),
				ReadOnlyRootFilesystem:   ptr.To(true),
				Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
			}, podSpec.Containers[0].SecurityContext)
		})
	}
}

func TestControllerSidecarsConnectToPluginControllerEndpoint(t *testing.T) {
	plugin := NewPluginDeployment(deploymentTestNamespace, deploymentTestServiceAccount, "csi-node-driver-registrar:test", "livenessprobe:test", "longhorn-manager:test",
		"http://longhorn-backend:9500/v1", deploymentTestKubeletRootDir, nil, "", "", "", corev1.PullIfNotPresent, nil,
		&longhorn.Setting{Value: string(types.CniNetworkNone)}, nil, false).daemonSet
	pluginContainer := findContainer(t, plugin.Spec.Template.Spec.Containers, types.CSIPluginName)
	assert.Contains(t, pluginContainer.Args, "--controller-endpoint="+GetCSIControllerEndpoint())
	assert.Contains(t, pluginContainer.Env, corev1.EnvVar{Name: "CSI_ENDPOINT", Value: GetCSIEndpoint()})

	for _, test := range controllerSidecarDeployments() {
		t.Run(test.name, func(t *testing.T) {
			container := findContainer(t, test.deployment.Spec.Template.Spec.Containers, test.name)
			assert.Contains(t, container.Args, "--csi-address=$(ADDRESS)")
			assert.Contains(t, container.Env, corev1.EnvVar{Name: "ADDRESS", Value: GetInContainerCSIControllerSocketFilePath()})
		})
	}
}

func findContainer(t *testing.T, containers []corev1.Container, name string) corev1.Container {
	for _, container := range containers {
		if container.Name == name {
			return container
		}
	}
	require.FailNow(t, "container not found", "no container named %q", name)
	return corev1.Container{}
}
