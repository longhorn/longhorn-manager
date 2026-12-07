package csi

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/longhorn/longhorn-manager/types"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

func csiSecurityTestObjects(resources *corev1.ResourceRequirements) map[string]runtime.Object {
	const namespace = "test-system"
	const rootDir = "/var/lib/kubelet"
	tolerations := []corev1.Toleration{{Key: "storage", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}}
	nodeSelector := map[string]string{"storage": "true"}
	image := func(name string) string { return "registry.example/" + name + ":test" }

	attacher := NewAttacherDeployment(namespace, "controller-account", image(types.CSIAttacherName), rootDir, 2, CSIPodAntiAffinityPresetHard, tolerations, "[]", "test-priority", "test-registry", corev1.PullIfNotPresent, nodeSelector, resources)
	provisioner := NewProvisionerDeployment(namespace, "controller-account", image(types.CSIProvisionerName), rootDir, 2, CSIPodAntiAffinityPresetHard, tolerations, "[]", "test-priority", "test-registry", corev1.PullIfNotPresent, nodeSelector, resources)
	resizer := NewResizerDeployment(namespace, "controller-account", image(types.CSIResizerName), rootDir, 2, CSIPodAntiAffinityPresetHard, tolerations, "[]", "test-priority", "test-registry", corev1.PullIfNotPresent, nodeSelector, resources)
	snapshotter := NewSnapshotterDeployment(namespace, "controller-account", image(types.CSISnapshotterName), rootDir, 2, CSIPodAntiAffinityPresetHard, tolerations, "[]", "test-priority", "test-registry", corev1.PullIfNotPresent, nodeSelector, resources, true)
	plugin := NewPluginDeployment(namespace, "node-account", image("node-driver-registrar"), image("longhorn-liveness-probe"), image(types.CSIPluginName), "http://manager.example:9500", rootDir, tolerations, "[]", "test-priority", "test-registry", corev1.PullIfNotPresent, nodeSelector,
		&longhorn.Setting{Value: string(types.CniNetworkNone)}, &types.ComponentResourceLimits{CSIPlugin: resources, CSINodeDriverRegistrar: resources, CSILivenessProbe: resources}, true)
	return map[string]runtime.Object{
		types.CSIAttacherName: attacher.deployment, types.CSIProvisionerName: provisioner.deployment,
		types.CSIResizerName: resizer.deployment, types.CSISnapshotterName: snapshotter.deployment,
		types.CSIPluginName: plugin.daemonSet,
	}
}

func TestCSIDeploymentSecurityContexts(t *testing.T) {
	resources := &corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("32Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("200m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
	}
	for name, object := range csiSecurityTestObjects(resources) {
		t.Run(name, func(t *testing.T) {
			var podSpec corev1.PodSpec
			switch workload := object.(type) {
			case *appsv1.Deployment:
				podSpec = workload.Spec.Template.Spec
				require.Len(t, podSpec.Containers, 1)
				assert.Equal(t, "controller-account", podSpec.ServiceAccountName)
				assert.EqualValues(t, 2, *workload.Spec.Replicas)
				assert.Equal(t, []corev1.VolumeMount{{Name: "socket-dir", MountPath: GetInContainerCSISocketDir()}}, podSpec.Containers[0].VolumeMounts)
				assert.Contains(t, podSpec.Containers[0].Args, "--csi-address=$(ADDRESS)")
				require.Len(t, podSpec.Containers[0].Ports, 1)
				assert.EqualValues(t, types.CSISidecarMetricsPort, podSpec.Containers[0].Ports[0].ContainerPort)
			case *appsv1.DaemonSet:
				podSpec = workload.Spec.Template.Spec
				require.Len(t, podSpec.Containers, 3)
				assert.Equal(t, "node-account", podSpec.ServiceAccountName)
			default:
				t.Fatalf("unexpected CSI workload %T", object)
			}
			for _, container := range podSpec.Containers {
				assert.Equal(t, "registry.example/"+container.Name+":test", container.Image)
				assert.Equal(t, corev1.PullIfNotPresent, container.ImagePullPolicy)
				assert.Equal(t, *resources, container.Resources)
				switch container.Name {
				case "node-driver-registrar":
					assert.Equal(t, &corev1.SecurityContext{Privileged: ptr.To(true)}, container.SecurityContext)
				case types.CSIPluginName:
					assert.Equal(t, &corev1.SecurityContext{
						Privileged: ptr.To(true), Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"SYS_ADMIN"}},
						AllowPrivilegeEscalation: ptr.To(true),
					}, container.SecurityContext)
				default:
					assert.Equal(t, &corev1.SecurityContext{AllowPrivilegeEscalation: ptr.To(false)}, container.SecurityContext)
				}
			}
		})
	}
}
