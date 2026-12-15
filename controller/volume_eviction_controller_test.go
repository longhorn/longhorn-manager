package controller

import (
	. "gopkg.in/check.v1"

	"k8s.io/client-go/tools/record"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

// TestRecordEvictionBlocked verifies that the event is recorded when the block
// starts or its message changes, and not again while the block stays.
func (s *TestSuite) TestRecordEvictionBlocked(c *C) {
	recorder := record.NewFakeRecorder(10)
	vec := &VolumeEvictionController{eventRecorder: recorder}
	volume := &longhorn.Volume{ObjectMeta: metav1.ObjectMeta{Name: TestVolumeName}}

	vec.recordEvictionBlocked(volume, "blocked by node-1")
	vec.recordEvictionBlocked(volume, "blocked by node-1")
	c.Assert(recorder.Events, HasLen, 1)

	vec.recordEvictionBlocked(volume, "blocked by node-2")
	c.Assert(recorder.Events, HasLen, 2)

	// A block that ends and starts again is recorded again.
	vec.blockedEvictions.Delete(volume.Name)
	vec.recordEvictionBlocked(volume, "blocked by node-2")
	c.Assert(recorder.Events, HasLen, 3)
}
