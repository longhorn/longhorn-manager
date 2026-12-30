package controller

import (
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"

	"github.com/longhorn/longhorn-manager/datastore"
	"github.com/longhorn/longhorn-manager/engineapi"

	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
)

type snapshotLimiterProxy struct {
	engineapi.EngineClientProxy
	purgeChecked bool
	purgeErr     error
}

func (p *snapshotLimiterProxy) SnapshotPurgeStatus(engineapi.DataEngineObject) (map[string]*longhorn.PurgeStatus, error) {
	p.purgeChecked = true
	if p.purgeErr != nil {
		return nil, p.purgeErr
	}
	return map[string]*longhorn.PurgeStatus{"replica": {IsPurging: true}}, nil
}

func TestSnapshotConcurrentLimiterCheckEngineBusy(t *testing.T) {
	probeErr := errors.New("purge status unavailable")
	for _, tc := range []struct {
		name         string
		state        longhorn.InstanceState
		purgeErr     error
		wantProbe    bool
		wantBusy     bool
		wantWarnings int
	}{
		{name: "stopped engine without an image", state: longhorn.InstanceStateStopped, purgeErr: probeErr},
		{name: "running engine with failed probes", state: longhorn.InstanceStateRunning, purgeErr: probeErr, wantProbe: true, wantWarnings: 2},
		{name: "running engine purging", state: longhorn.InstanceStateRunning, wantProbe: true, wantBusy: true},
		{name: "unknown engine state while purging", state: longhorn.InstanceStateUnknown, wantProbe: true, wantBusy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger, hook := test.NewNullLogger()
			logger.SetLevel(logrus.WarnLevel)
			limiter := &SnapshotConcurrentLimiter{logger: logger}
			proxy := &snapshotLimiterProxy{purgeErr: tc.purgeErr}
			engine := &longhorn.Engine{}
			engine.Spec.DataEngine = longhorn.DataEngineTypeV1
			engine.Status.CurrentState = tc.state

			busy := limiter.checkEngineBusy(engine, proxy, &datastore.DataStore{})

			assert.Equal(t, tc.wantProbe, proxy.purgeChecked, "purge status queried")
			assert.Equal(t, tc.wantBusy, busy, "engine busy")
			assert.Len(t, hook.AllEntries(), tc.wantWarnings)
		})
	}
}
