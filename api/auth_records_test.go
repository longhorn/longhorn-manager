package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/handlers"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"k8s.io/apiserver/pkg/authentication/user"
)

// fakeRecordClock is a clock that moves only when the test moves it.
type fakeRecordClock struct {
	now time.Time
}

func (c *fakeRecordClock) Now() time.Time {
	return c.now
}

func (c *fakeRecordClock) advance(d time.Duration) {
	c.now = c.now.Add(d)
}

type recorderTestEnv struct {
	recorder *decisionRecorder
	clock    *fakeRecordClock
	logs     *test.Hook
}

func newRecorderTestEnv(capacity int) *recorderTestEnv {
	logger, logs := test.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)
	clock := &fakeRecordClock{now: time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)}
	recorder := newDecisionRecorder(logger)
	recorder.now = clock.Now
	recorder.capacity = capacity
	return &recorderTestEnv{recorder: recorder, clock: clock, logs: logs}
}

// info returns the entries logged at Info, the level a default installation
// prints.
func (e *recorderTestEnv) info() []*logrus.Entry {
	var entries []*logrus.Entry
	for _, entry := range e.logs.AllEntries() {
		if entry.Level <= logrus.InfoLevel {
			entries = append(entries, entry)
		}
	}
	return entries
}

func (e *recorderTestEnv) record(req *http.Request, d authDecision) {
	d.req = req
	e.recorder.record(AuthModeAudit, d)
}

func recordTestRequest(peer string) *http.Request {
	req := httptest.NewRequest("GET", "/v1/volumes/vol-1", nil)
	req.RemoteAddr = peer
	return req
}

var (
	recordTestCaller = &user.DefaultInfo{Name: "system:serviceaccount:longhorn-system:longhorn-service-account", Groups: []string{"system:serviceaccounts", "system:authenticated"}}

	recordTestAllow = authDecision{
		route:   "GET /v1/volumes/{name}",
		caller:  recordTestCaller,
		check:   `get volumes.longhorn.io "vol-1" in namespace "longhorn-system"`,
		verdict: authVerdictAllow,
	}
	recordTestAnonymous = authDecision{
		route:   "GET /v1/volumes/{name}",
		check:   authCheckAuthentication,
		verdict: authVerdictDeny,
		reason:  "no bearer token",
	}
)

func TestDecisionRecordFirstOfEachKindIsLoggedAtInfoWithSourceAndIntent(t *testing.T) {
	env := newRecorderTestEnv(decisionRecordCapacity)
	req := recordTestRequest("10.42.1.7:51234")
	req.Header.Set("User-Agent", "longhorn-csi-plugin")
	req.Header.Set("X-Forwarded-For", "10.42.2.3")
	req.Header.Set(headerForwardedBy, "node-2")

	env.record(req, recordTestAllow)

	info := env.info()
	require.Len(t, info, 1)
	assert.Equal(t, decisionMessage, info[0].Message)
	assert.Equal(t, logrus.Fields{
		"record":       decisionRecordFirstSeen,
		"mode":         "audit",
		"caller":       recordTestCaller.Name,
		"groups":       "system:serviceaccounts,system:authenticated",
		"peer":         "10.42.1.7:51234",
		"forwardedFor": "10.42.2.3",
		"forwardedBy":  "node-2",
		"userAgent":    "longhorn-csi-plugin",
		"method":       "GET",
		"path":         "/v1/volumes/vol-1",
		"route":        recordTestAllow.route,
		"check":        recordTestAllow.check,
		"verdict":      authVerdictAllow,
	}, info[0].Data)
}

func TestDecisionRecordRepeatsWithinAWindowAreNotLoggedAtInfo(t *testing.T) {
	env := newRecorderTestEnv(decisionRecordCapacity)

	for range 3 {
		env.record(recordTestRequest("10.42.1.7:51234"), recordTestAllow)
		env.clock.advance(time.Second)
	}

	require.Len(t, env.info(), 1)
	entries := env.logs.AllEntries()
	require.Len(t, entries, 3, "every decision is still logged once")
	for _, entry := range entries[1:] {
		assert.Equal(t, logrus.DebugLevel, entry.Level)
		assert.Equal(t, decisionRecordRepeat, entry.Data["record"])
	}
}

func TestDecisionRecordSummaryCountsTheRepeatsOfAWindow(t *testing.T) {
	env := newRecorderTestEnv(decisionRecordCapacity)
	start := env.clock.now

	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)
	for i := range 999 {
		env.clock.advance(100 * time.Millisecond)
		req := recordTestRequest("10.42.1.7:1000")
		req.Header.Set("User-Agent", "client-"+string(rune('a'+i%26)))
		env.record(req, recordTestAllow)
	}
	// One kind that is not repeated gets no summary.
	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAnonymous)
	env.clock.advance(time.Minute)
	env.logs.Reset()

	env.recorder.flush(decisionFlushWindow)

	info := env.info()
	require.Len(t, info, 1)
	assert.Equal(t, decisionSummaryMessage, info[0].Message)
	assert.Equal(t, decisionRecordSummary, info[0].Data["record"])
	assert.Equal(t, decisionFlushWindow, info[0].Data["flush"])
	assert.Equal(t, 999, info[0].Data["count"])
	assert.Equal(t, start.Add(100*time.Millisecond).Format(time.RFC3339), info[0].Data["first"])
	assert.Equal(t, start.Add(999*100*time.Millisecond).Format(time.RFC3339), info[0].Data["last"])
	assert.Equal(t, "5m0s", info[0].Data["window"])
	assert.Equal(t, recordTestCaller.Name, info[0].Data["caller"])
	assert.Equal(t, recordTestAllow.route, info[0].Data["route"])
	assert.Equal(t, "client-"+string(rune('a'+998%26)), info[0].Data["userAgent"], "the sample is the last repeat")

	// The next window counts from zero.
	env.logs.Reset()
	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)
	env.recorder.flush(decisionFlushWindow)
	info = env.info()
	require.Len(t, info, 1)
	assert.Equal(t, 1, info[0].Data["count"])
}

func TestDecisionRecordKindIdleForAWindowIsFirstSeenAgain(t *testing.T) {
	env := newRecorderTestEnv(decisionRecordCapacity)

	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)
	env.recorder.flush(decisionFlushWindow)
	// Seen in the first window, so still known in the second.
	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)
	assert.Len(t, env.info(), 1)

	env.recorder.flush(decisionFlushWindow) // summary of 1 repeat
	env.recorder.flush(decisionFlushWindow) // a whole window without it
	env.logs.Reset()

	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)

	info := env.info()
	require.Len(t, info, 1)
	assert.Equal(t, decisionRecordFirstSeen, info[0].Data["record"])
}

func TestDecisionRecordNewKindAfterAWindowIsFirstSeen(t *testing.T) {
	env := newRecorderTestEnv(decisionRecordCapacity)
	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)
	env.recorder.flush(decisionFlushWindow)
	env.logs.Reset()

	denied := recordTestAllow
	denied.verdict, denied.reason = authVerdictDeny, "no RBAC rule matched"
	env.record(recordTestRequest("10.42.1.7:1000"), denied)

	info := env.info()
	require.Len(t, info, 1)
	assert.Equal(t, decisionRecordFirstSeen, info[0].Data["record"])
	assert.Equal(t, authVerdictDeny, info[0].Data["verdict"])
}

func TestDecisionRecordEvictionLogsTheSummaryFirst(t *testing.T) {
	env := newRecorderTestEnv(2)
	kind := func(name string) authDecision {
		d := recordTestAllow
		d.check = `get volumes.longhorn.io "` + name + `" in namespace "longhorn-system"`
		return d
	}

	env.record(recordTestRequest("10.42.1.7:1000"), kind("a"))
	env.record(recordTestRequest("10.42.1.7:1000"), kind("a"))
	env.record(recordTestRequest("10.42.1.7:1000"), kind("a"))
	env.record(recordTestRequest("10.42.1.7:1000"), kind("b"))
	env.logs.Reset()

	// "a" was seen least recently.
	env.record(recordTestRequest("10.42.1.7:1000"), kind("c"))

	info := env.info()
	require.Len(t, info, 2)
	assert.Equal(t, decisionSummaryMessage, info[0].Message)
	assert.Equal(t, decisionFlushEviction, info[0].Data["flush"])
	assert.Equal(t, kind("a").check, info[0].Data["check"])
	assert.Equal(t, 2, info[0].Data["count"])
	assert.Equal(t, decisionRecordFirstSeen, info[1].Data["record"])
	assert.Equal(t, kind("c").check, info[1].Data["check"])
	assert.Len(t, env.recorder.tallies, 2)

	// "a" was forgotten.
	env.logs.Reset()
	env.record(recordTestRequest("10.42.1.7:1000"), kind("a"))
	require.NotEmpty(t, env.info())
	assert.Equal(t, decisionRecordFirstSeen, env.info()[len(env.info())-1].Data["record"])
}

func TestDecisionRecordShutdownFlushesEverySummary(t *testing.T) {
	env := newRecorderTestEnv(decisionRecordCapacity)
	auth := &Auth{mode: AuthModeAudit, records: env.recorder}

	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)
	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)
	env.record(recordTestRequest("10.42.1.8:1000"), recordTestAnonymous)
	env.record(recordTestRequest("10.42.1.8:1000"), recordTestAnonymous)
	env.logs.Reset()

	auth.FlushDecisionSummaries()

	info := env.info()
	require.Len(t, info, 2)
	for _, entry := range info {
		assert.Equal(t, decisionFlushShutdown, entry.Data["flush"])
		assert.Equal(t, 1, entry.Data["count"])
	}
}

func TestDecisionRecordRunLogsSummariesUntilStopped(t *testing.T) {
	env := newRecorderTestEnv(decisionRecordCapacity)
	env.recorder.window = time.Millisecond
	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)
	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		env.recorder.run(ctx)
		close(done)
	}()
	assert.Eventually(t, func() bool {
		for _, entry := range env.logs.AllEntries() {
			if entry.Message == decisionSummaryMessage && entry.Data["flush"] == decisionFlushWindow {
				return entry.Data["count"] == 1
			}
		}
		return false
	}, 5*time.Second, time.Millisecond)
	cancel()
	<-done
}

func TestDecisionRecordAnonymousKindIsKeyedByPeerHost(t *testing.T) {
	env := newRecorderTestEnv(decisionRecordCapacity)

	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAnonymous)
	env.record(recordTestRequest("10.42.1.7:2000"), recordTestAnonymous) // same host, new connection
	env.record(recordTestRequest("10.42.1.8:1000"), recordTestAnonymous)
	// A caller is one kind from any peer.
	env.record(recordTestRequest("10.42.1.7:1000"), recordTestAllow)
	env.record(recordTestRequest("10.42.1.9:1000"), recordTestAllow)

	var peers []string
	for _, entry := range env.info() {
		peers = append(peers, entry.Data["peer"].(string))
	}
	assert.Equal(t, []string{"10.42.1.7:1000", "10.42.1.8:1000", "10.42.1.7:1000"}, peers)
}

func TestDecisionRecordLogsNoCredential(t *testing.T) {
	const secret = "s3cr3t-credential"
	for _, mode := range []AuthMode{AuthModeAudit, AuthModeEnforced} {
		t.Run(string(mode), func(t *testing.T) {
			env := newAuthTestEnv(t, mode, "get")
			for _, token := range []string{tokenDedicatedAudience, secret} {
				req := httptest.NewRequest("GET", nodeItemPath+"?token="+secret+"&access_token="+secret, nil)
				req.Header.Set("Authorization", "Bearer "+token)
				req.Header.Set("Proxy-Authorization", "Basic "+secret)
				req.Header.Set("Cookie", "token="+secret)
				req.Header.Set("X-API-Key", secret)
				req.Header.Set("X-Auth-Token", secret)
				env.router.ServeHTTP(httptest.NewRecorder(), req)
			}

			entries := env.logs.AllEntries()
			require.NotEmpty(t, entries)
			for _, entry := range entries {
				for name, value := range entry.Data {
					text := strings.ToLower(name + "=" + toLogString(value))
					assert.NotContains(t, text, secret)
					assert.NotContains(t, text, strings.ToLower(tokenDedicatedAudience))
				}
			}
		})
	}
}

func toLogString(value any) string {
	return fmt.Sprint(value)
}

func TestDecisionRecordBoundsTheValuesAClientSets(t *testing.T) {
	env := newRecorderTestEnv(decisionRecordCapacity)
	req := recordTestRequest("10.42.1.7:1000")
	req.URL.Path = "/v1/volumes/" + strings.Repeat("v", 4000)
	req.Header.Set("User-Agent", strings.Repeat("u", 4000))
	req.Header.Add("X-Forwarded-For", strings.Repeat("1.2.3.4, ", 500))
	req.Header.Add("X-Forwarded-For", "5.6.7.8")
	req.Header.Set(headerForwardedBy, strings.Repeat("n", 4000))
	d := recordTestAnonymous
	d.reason = strings.Repeat("r", 4000)
	d.check = strings.Repeat("c", 4000)

	env.record(req, d)

	info := env.info()
	require.Len(t, info, 1)
	for name, limit := range map[string]int{
		"userAgent":    decisionMaxUserAgent,
		"forwardedFor": decisionMaxForwardedFor,
		"forwardedBy":  decisionMaxForwardedBy,
		"path":         decisionMaxPath,
		"reason":       decisionMaxReason,
		"check":        decisionMaxCheck,
	} {
		value, ok := info[0].Data[name].(string)
		require.True(t, ok, name)
		assert.LessOrEqual(t, len(value), limit, name)
		assert.True(t, strings.HasSuffix(value, "...(truncated)"), name)
	}
}

func TestDecisionRecordTruncationKeepsUTF8Whole(t *testing.T) {
	value := truncateForLog(strings.Repeat("\u00e9", 100), 31)
	assert.LessOrEqual(t, len(value), 31)
	assert.True(t, strings.HasSuffix(value, "...(truncated)"))
	assert.Equal(t, strings.Repeat("\u00e9", 8)+"...(truncated)", value)
}

func TestDecisionRecordPeerIsTheConnectionNotTheForwardedForValue(t *testing.T) {
	env := newAuthTestEnv(t, AuthModeEnforced)
	handler := WithPeerAddress(handlers.ProxyHeaders(env.router))

	for _, forwardedFor := range []string{"203.0.113.1", "203.0.113.2", "203.0.113.3"} {
		req := httptest.NewRequest("GET", nodeItemPath, nil)
		req.RemoteAddr = "10.42.1.7:40000"
		req.Header.Set("X-Forwarded-For", forwardedFor)
		handler.ServeHTTP(httptest.NewRecorder(), req)
	}

	var info []*logrus.Entry
	for _, entry := range env.logs.AllEntries() {
		if entry.Level <= logrus.InfoLevel && entry.Data["verdict"] != nil {
			info = append(info, entry)
		}
	}
	require.Len(t, info, 1, "a client cannot make itself a new peer with X-Forwarded-For")
	assert.Equal(t, "10.42.1.7:40000", info[0].Data["peer"])
	assert.Equal(t, "203.0.113.1", info[0].Data["forwardedFor"])
}

func TestDecisionRecordDisabledModeLogsNothing(t *testing.T) {
	env := newAuthTestEnv(t, AuthModeDisabled)
	for range 3 {
		env.do("GET", nodeItemPath, "", "")
		env.do("PUT", nodeItemPath, tokenDedicatedAudience, disableSchedulingBody)
	}
	env.server.auth.FlushDecisionSummaries()
	env.server.auth.RunDecisionSummaries(context.Background()) // returns at once

	assert.Empty(t, env.decisionLogs())
	for _, entry := range env.logs.AllEntries() {
		assert.NotEqual(t, decisionSummaryMessage, entry.Message)
	}
}

func TestDecisionRecordForwardedRequestNamesTheForwardingNode(t *testing.T) {
	targetServer := httptest.NewUnstartedServer(nil)
	t.Cleanup(targetServer.Close)
	addresses := map[string]string{forwardTestPeerNode: targetServer.Listener.Addr().String()}

	target, _, _ := newForwardTestEnv(t, AuthModeEnforced, addresses, "get supportbundles")
	targetServer.Config.Handler = WithPeerAddress(target.router)
	targetServer.Start()
	first, _, _ := newForwardTestEnv(t, AuthModeEnforced, addresses, "get supportbundles")

	first.do("GET", supportBundleOnPeerPath, tokenDedicatedAudience, "")

	var records []*logrus.Entry
	for _, entry := range target.logs.AllEntries() {
		if entry.Data["record"] == decisionRecordFirstSeen {
			records = append(records, entry)
		}
	}
	require.Len(t, records, 1)
	assert.Equal(t, authTestNode, records[0].Data["forwardedBy"])
	assert.Equal(t, "alice", records[0].Data["caller"])
	// With delegation, the peer is the client of the manager that forwarded
	// the request, and that manager is the forwarder peer.
	assert.Equal(t, "192.0.2.1:1234", records[0].Data["peer"])
	assert.True(t, strings.HasPrefix(records[0].Data["forwarderPeer"].(string), "127.0.0.1:"), records[0].Data["forwarderPeer"])

	for _, entry := range first.logs.AllEntries() {
		assert.Nil(t, entry.Data["forwardedBy"], "the request came from the client")
	}
}

func TestDecisionRecordDocumentTextMatchesTheValues(t *testing.T) {
	assert.Equal(t, decisionRecordWindowText, fmt.Sprintf("%d minutes", int(decisionRecordWindow/time.Minute)))
	assert.Equal(t, decisionRecordCapacityText, fmt.Sprint(decisionRecordCapacity))
	assert.Equal(t, decisionMaxLengthText, fmt.Sprint(max(decisionMaxUserAgent, decisionMaxForwardedFor,
		decisionMaxForwardedBy, decisionMaxPath, decisionMaxReason, decisionMaxCheck, decisionMaxGroups)))
}

// Requests and summaries run at the same time; run with -race.
func TestDecisionRecordConcurrentRequestsAndSummaries(t *testing.T) {
	env := newRecorderTestEnv(8)
	env.recorder.now = time.Now
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			env.recorder.flush(decisionFlushWindow)
		}
	}()
	var requests sync.WaitGroup
	for worker := range 8 {
		requests.Add(1)
		go func() {
			defer requests.Done()
			for i := range 500 {
				d := recordTestAllow
				d.check = fmt.Sprintf("check %d", (worker+i)%12)
				d.req = recordTestRequest("10.42.1.7:1000")
				env.recorder.record(AuthModeAudit, d)
			}
		}()
	}
	requests.Wait()
	cancel()
	<-done
	env.recorder.flush(decisionFlushShutdown)

	assert.LessOrEqual(t, len(env.recorder.tallies), 8)
	assert.Equal(t, env.recorder.order.Len(), len(env.recorder.tallies))
}
