package controller

import (
	"context"

	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/kubernetes/pkg/controller"

	apiextensionsfake "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/types"
	"github.com/longhorn/longhorn-manager/util"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake"
)

// A recurring job pod calls the REST API, so the CronJob that the controller
// creates for a recurring job must mount a token for that API.
func (s *TestSuite) TestRecurringJobCronJobMountsLonghornAPIToken(c *C) {
	kubeClient := fake.NewSimpleClientset()                   // nolint: staticcheck
	lhClient := lhfake.NewSimpleClientset()                   // nolint: staticcheck
	extensionClient := apiextensionsfake.NewSimpleClientset() // nolint: staticcheck
	informerFactories := util.NewInformerFactories(TestNamespace, kubeClient, lhClient, controller.NoResyncPeriodFunc())
	ds := datastore.NewDataStoreForGlobal(TestNamespace, lhClient, kubeClient, extensionClient, informerFactories)

	rjc, err := NewRecurringJobController(logrus.StandardLogger(), ds, scheme.Scheme, kubeClient,
		TestNamespace, TestNode1, TestServiceAccount, TestManagerImage)
	c.Assert(err, IsNil)

	recurringJob := newRecurringJob(TestRecurringJobName, longhorn.RecurringJobSpec{
		Name: TestRecurringJobName,
		Task: longhorn.RecurringJobTypeSnapshot,
		Cron: "* * * * *",
	})
	c.Assert(rjc.reconcileRecurringJob(recurringJob), IsNil)

	cronJob, err := kubeClient.BatchV1().CronJobs(TestNamespace).Get(context.TODO(), TestRecurringJobName, metav1.GetOptions{})
	c.Assert(err, IsNil)
	podSpec := cronJob.Spec.JobTemplate.Spec.Template.Spec

	tokenVolume := ""
	for _, volume := range podSpec.Volumes {
		if volume.Projected == nil {
			continue
		}
		for _, source := range volume.Projected.Sources {
			if source.ServiceAccountToken != nil && source.ServiceAccountToken.Audience == types.LonghornAPIAudience {
				c.Assert(tokenVolume, Equals, "")
				tokenVolume = volume.Name
			}
		}
	}
	c.Assert(tokenVolume, Not(Equals), "")

	c.Assert(podSpec.Containers, HasLen, 1)
	mounted := false
	for _, mount := range podSpec.Containers[0].VolumeMounts {
		if mount.Name == tokenVolume {
			mounted = true
		}
	}
	c.Assert(mounted, Equals, true)
}
