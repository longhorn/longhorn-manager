package types

import (
	"io/fs"
	"os"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

const (
	LonghornManagerDaemonSetName = "longhorn-manager"
	LonghornManagerContainerName = LonghornManagerDaemonSetName
	LonghornUIDeploymentName     = "longhorn-ui"

	// LonghornGlobalManagerName names the longhorn-global-manager Deployment,
	// its leader-election Lease, and the controller identity of the
	// controllers it hosts.
	LonghornGlobalManagerName = "longhorn-global-manager"

	DriverDeployerName              = "longhorn-driver-deployer"
	CSIAttacherName                 = "csi-attacher"
	CSIProvisionerName              = "csi-provisioner"
	CSIResizerName                  = "csi-resizer"
	CSISnapshotterName              = "csi-snapshotter"
	CSIPluginName                   = "longhorn-csi-plugin"
	CSIControllerServiceAccountName = "longhorn-csi-service-account"
)

// AddGoCoverDirToPod adds GOCOVERDIR env and host path volume to a pod.
// It's used to collect coverage data from a pod.
func AddGoCoverDirToPod(pod *corev1.Pod) {
	if pod == nil || len(pod.Spec.Containers) == 0 {
		return
	}

	goCoverDir := os.Getenv("GOCOVERDIR")
	if goCoverDir == "" {
		return
	}

	pod.Spec.Containers[0].Env = append(
		pod.Spec.Containers[0].Env,
		corev1.EnvVar{Name: "GOCOVERDIR", Value: goCoverDir},
	)
	pod.Spec.Containers[0].VolumeMounts = append(
		pod.Spec.Containers[0].VolumeMounts,
		corev1.VolumeMount{Name: "go-cover-dir", MountPath: goCoverDir},
	)
	hostPathType := corev1.HostPathDirectoryOrCreate
	pod.Spec.Volumes = append(
		pod.Spec.Volumes,
		corev1.Volume{
			Name: "go-cover-dir",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: goCoverDir,
					Type: &hostPathType,
				},
			},
		},
	)
}

// AddGoCoverDirToDaemonSet adds GOCOVERDIR env and host path volume to a daemonset.
// It's used to collect coverage data from a daemonset.
func AddGoCoverDirToDaemonSet(daemonset *appsv1.DaemonSet) {
	if daemonset == nil || len(daemonset.Spec.Template.Spec.Containers) == 0 {
		return
	}

	goCoverDir := os.Getenv("GOCOVERDIR")
	if goCoverDir == "" {
		return
	}

	daemonset.Spec.Template.Spec.Containers[0].Env = append(
		daemonset.Spec.Template.Spec.Containers[0].Env,
		corev1.EnvVar{Name: "GOCOVERDIR", Value: goCoverDir},
	)
	daemonset.Spec.Template.Spec.Containers[0].VolumeMounts = append(
		daemonset.Spec.Template.Spec.Containers[0].VolumeMounts,
		corev1.VolumeMount{Name: "go-cover-dir", MountPath: goCoverDir},
	)
	hostPathType := corev1.HostPathDirectoryOrCreate
	daemonset.Spec.Template.Spec.Volumes = append(
		daemonset.Spec.Template.Spec.Volumes,
		corev1.Volume{
			Name: "go-cover-dir",
			VolumeSource: corev1.VolumeSource{
				HostPath: &corev1.HostPathVolumeSource{
					Path: goCoverDir,
					Type: &hostPathType,
				},
			},
		},
	)
}

func UpdateDaemonSetTemplateBasedOnCNISettings(daemonSet *appsv1.DaemonSet, endpointNetworkForRWXVolume *longhorn.Setting) {
	if daemonSet == nil {
		return
	}

	logger := logrus.WithField("daemonSet", daemonSet.Name)
	logger.Infof("Updating DaemonSet template for endpoint network for RWX volume %v", endpointNetworkForRWXVolume)

	updateAnnotation := func() {
		annotKey := string(CNIAnnotationNetworks)
		annotValue := ""
		if endpointNetworkForRWXVolume.Value != string(CniNetworkNone) {
			annotValue = CreateCniAnnotationFromSetting(endpointNetworkForRWXVolume, EndpointNetworkInterface)
		}

		logger.WithFields(logrus.Fields{
			"oldValue": daemonSet.Spec.Template.Annotations[annotKey],
			"newValue": annotValue,
		}).Debugf("Updating template %v annotation", annotKey)

		if daemonSet.Spec.Template.Annotations == nil {
			daemonSet.Spec.Template.Annotations = make(map[string]string)
		}

		daemonSet.Spec.Template.Annotations[annotKey] = annotValue

		if annotValue == "" {
			delete(daemonSet.Spec.Template.Annotations, annotKey)
		}
	}

	updateAnnotation()
}

// The driver deployer Deployment of the chart in longhorn/longhorn mounts the
// same token at the same place; keep the two in step.
const (
	longhornAPITokenVolumeName = "longhorn-api-token"
	longhornAPITokenDirectory  = "/var/run/secrets/longhorn.io/api"
	longhornAPITokenFileName   = "token"

	// LonghornAPITokenFile is where a Longhorn component finds the token it
	// presents to the Longhorn REST API.
	LonghornAPITokenFile = longhornAPITokenDirectory + "/" + longhornAPITokenFileName

	// longhornAPITokenExpirationSeconds is how long such a token lives. The
	// kubelet replaces it in the file well before that.
	longhornAPITokenExpirationSeconds = 3600
)

// AddLonghornAPITokenToPodSpec gives one container of a pod a ServiceAccount
// token for the Longhorn REST API, at LonghornAPITokenFile. The token is
// issued for LonghornAPIAudience only, so it is of no use against the
// Kubernetes API server.
func AddLonghornAPITokenToPodSpec(podSpec *corev1.PodSpec, containerName string) {
	podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
		Name: longhornAPITokenVolumeName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{
					{
						ServiceAccountToken: &corev1.ServiceAccountTokenProjection{
							Audience:          LonghornAPIAudience,
							ExpirationSeconds: new(int64(longhornAPITokenExpirationSeconds)),
							Path:              longhornAPITokenFileName,
						},
					},
				},
			},
		},
	})

	for i := range podSpec.Containers {
		if podSpec.Containers[i].Name != containerName {
			continue
		}
		podSpec.Containers[i].VolumeMounts = append(podSpec.Containers[i].VolumeMounts, corev1.VolumeMount{
			Name:      longhornAPITokenVolumeName,
			MountPath: longhornAPITokenDirectory,
			ReadOnly:  true,
		})
	}
}

// GetLonghornAPITokenFile returns the token file of this pod for the Longhorn
// REST API, or an empty string when the pod has none. That is the case when
// the pod was created from a manifest older than its image. The REST API then
// serves the pod only while it does not enforce authentication.
func GetLonghornAPITokenFile() string {
	if _, err := os.Stat(LonghornAPITokenFile); errors.Is(err, fs.ErrNotExist) {
		logrus.Warnf("Cannot find the Longhorn API token file %v, calling the Longhorn API without a token", LonghornAPITokenFile)
		return ""
	}
	// A file that exists but cannot be read fails the requests of the client.
	return LonghornAPITokenFile
}
