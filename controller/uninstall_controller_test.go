package controller

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/kubernetes/pkg/controller"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

func (s *TestSuite) TestUninstallDeleteOrphans(c *C) {
	const (
		active   = "orphan-active"
		deleting = "orphan-deleting"
		stuck    = "orphan-stuck"
	)

	newTestOrphan := func(name string, deletedFor time.Duration) *longhorn.Orphan {
		orphan := newOrphan(longhorn.OrphanSpec{NodeID: TestNode1, Type: longhorn.OrphanTypeReplicaData}, longhorn.OrphanStatus{OwnerID: TestNode1})
		orphan.Name = name
		orphan.Namespace = TestNamespace
		orphan.Finalizers = []string{longhorn.SchemeGroupVersion.Group}
		if deletedFor > 0 {
			deletedAt := metav1.NewTime(time.Now().Add(-deletedFor))
			orphan.DeletionTimestamp = &deletedAt
		}
		return orphan
	}
	orphans := map[string]*longhorn.Orphan{
		active:   newTestOrphan(active, 0),
		deleting: newTestOrphan(deleting, gracePeriod/2),
		stuck:    newTestOrphan(stuck, gracePeriod*2),
	}

	kubeClient := fake.NewSimpleClientset()                                                   // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset(orphans[active], orphans[deleting], orphans[stuck]) // nolint: staticcheck
	extensionsClient := apiextensionsfake.NewSimpleClientset()                                // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionsClient, informerFactories)
	uc := &UninstallController{baseController: newBaseController("test-uninstall", logrus.StandardLogger()), namespace: TestNamespace, ds: ds}

	c.Assert(uc.deleteOrphans(orphans), IsNil)

	hasFinalizer := func(name string) bool {
		orphan, err := lhClient.LonghornV1beta2().Orphans(TestNamespace).Get(context.TODO(), name, metav1.GetOptions{})
		if datastore.ErrorIsNotFound(err) {
			return false
		}
		c.Assert(err, IsNil)
		return len(orphan.Finalizers) > 0
	}
	// The orphan controller gets the grace period to finish the cleanup.
	c.Assert(hasFinalizer(deleting), Equals, true)
	c.Assert(hasFinalizer(stuck), Equals, false)

	deleted := []string{}
	for _, action := range lhClient.Actions() {
		if a, ok := action.(interface{ GetName() string }); ok && action.GetVerb() == "delete" {
			deleted = append(deleted, a.GetName())
		}
	}
	c.Assert(deleted, DeepEquals, []string{active})
}
