package backend

import (
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/kubernetes/fake"

	corev1 "k8s.io/api/core/v1"
	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

const (
	testNamespace = "longhorn-system"
	testHostname  = "share-manager-vol"
	testVersion   = "V1"
	testClientID  = ClientID("client-1")
)

func newTestRecoveryBackend(t *testing.T, annotations, data map[string]string) *RecoveryBackend {
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:        types.GetConfigMapNameFromHostname(testHostname),
			Namespace:   testNamespace,
			Annotations: annotations,
		},
		Data: data,
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: testHostname, Namespace: testNamespace}}

	kubeClient := fake.NewSimpleClientset(configMap)           // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	informerFactories := util.NewInformerFactories(testNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(testNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	require.NoError(t, informerFactories.KubeInformerFactory.Core().V1().Pods().Informer().GetIndexer().Add(pod))

	return &RecoveryBackend{
		Namespace: testNamespace,
		Datastore: ds,
		Logger:    logrus.StandardLogger(),
	}
}

func TestRecoveryBackendMissingData(t *testing.T) {
	const missingData = "failed to get data from recovery backend"
	versionAnnotation := map[string]string{"version": testVersion}

	cases := map[string]struct {
		annotations map[string]string
		call        func(rb *RecoveryBackend) error
		expectErr   string
	}{
		"newConfigMap without share manager label": {
			call: func(rb *RecoveryBackend) error {
				_, err := rb.newConfigMap(testNamespace, "cm", testVersion, testHostname)
				return err
			},
			expectErr: "from share manager pod " + testHostname,
		},
		"AddClientID without data": {
			call:      func(rb *RecoveryBackend) error { return rb.AddClientID(testHostname, testVersion, testClientID) },
			expectErr: missingData,
		},
		"RemoveClientID without version": {
			call:      func(rb *RecoveryBackend) error { return rb.RemoveClientID(testHostname, testClientID) },
			expectErr: "failed to get version from configmap",
		},
		"RemoveClientID without data": {
			annotations: versionAnnotation,
			call:        func(rb *RecoveryBackend) error { return rb.RemoveClientID(testHostname, testClientID) },
			expectErr:   missingData,
		},
		"ReadClientIDs without data": {
			annotations: versionAnnotation,
			call: func(rb *RecoveryBackend) error {
				_, err := rb.ReadClientIDs(testHostname)
				return err
			},
			expectErr: missingData,
		},
		"AddRevokeFilehandle without data": {
			call: func(rb *RecoveryBackend) error {
				return rb.AddRevokeFilehandle(testHostname, testVersion, testClientID, "handle")
			},
			expectErr: missingData,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			rb := newTestRecoveryBackend(t, tc.annotations, nil)
			require.ErrorContains(t, tc.call(rb), tc.expectErr)
		})
	}
}

func TestRecoveryBackendAddClientID(t *testing.T) {
	rb := newTestRecoveryBackend(t, nil, map[string]string{testVersion: "{}"})
	require.NoError(t, rb.AddClientID(testHostname, testVersion, testClientID))

	configMap, err := rb.Datastore.GetConfigMapWithoutCache(testNamespace, types.GetConfigMapNameFromHostname(testHostname))
	require.NoError(t, err)
	assert.JSONEq(t, `{"client-1": []}`, configMap.Data[testVersion])
}
