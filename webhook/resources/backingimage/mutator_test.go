package backingimage

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/client-go/kubernetes/fake"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

const (
	mutatorTestNamespace  = "longhorn-system"
	mutatorTestSourceName = "src"
)

func newMutatorTestDataStore(t *testing.T, backingImages ...*longhorn.BackingImage) *datastore.DataStore {
	kubeClient := fake.NewSimpleClientset()                    // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                    // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck

	informerFactories := util.NewInformerFactories(mutatorTestNamespace, kubeClient, lhClient, 0)
	ds := datastore.NewDataStoreForGlobal(mutatorTestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)

	indexer := informerFactories.LhInformerFactory.Longhorn().V1beta2().BackingImages().Informer().GetIndexer()
	for _, backingImage := range backingImages {
		require.NoError(t, indexer.Add(backingImage))
	}
	return ds
}

func TestMutatorCreateClone(t *testing.T) {
	cases := map[string]struct {
		sourceChecksum string
		encryption     string
		expectErr      string
	}{
		"source without checksum":                        {"", "ignore", "source backing image src is not ready yet"},
		"source without checksum and default encryption": {"", "", "source backing image src is not ready yet"},
		"source with checksum":                           {"source-checksum", "ignore", ""},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			source := &longhorn.BackingImage{
				ObjectMeta: metav1.ObjectMeta{Name: mutatorTestSourceName, Namespace: mutatorTestNamespace},
				Spec:       longhorn.BackingImageSpec{Secret: "source-secret", SecretNamespace: "source-namespace"},
				Status:     longhorn.BackingImageStatus{Checksum: tc.sourceChecksum},
			}
			clone := &longhorn.BackingImage{
				ObjectMeta: metav1.ObjectMeta{Name: "clone", Namespace: mutatorTestNamespace},
				Spec: longhorn.BackingImageSpec{
					SourceType: longhorn.BackingImageDataSourceTypeClone,
					SourceParameters: map[string]string{
						longhorn.DataSourceTypeCloneParameterBackingImage: mutatorTestSourceName,
						longhorn.DataSourceTypeCloneParameterEncryption:   tc.encryption,
					},
					MinNumberOfCopies: 1,
				},
			}

			patchOps, err := NewMutator(newMutatorTestDataStore(t, source)).Create(nil, clone)
			if tc.expectErr != "" {
				require.ErrorContains(t, err, tc.expectErr)
				assert.Nil(t, patchOps)
				return
			}

			require.NoError(t, err)
			assert.Contains(t, patchOps, `{"op": "replace", "path": "/spec/secret", "value": "source-secret"}`)
			assert.Contains(t, patchOps, `{"op": "replace", "path": "/spec/secretNamespace", "value": "source-namespace"}`)
			assert.Contains(t, patchOps, `{"op": "replace", "path": "/spec/checksum", "value": "source-checksum"}`)
		})
	}
}
