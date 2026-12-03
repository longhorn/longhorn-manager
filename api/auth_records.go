package api

import (
	"context"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	clist "container/list"

	"github.com/sirupsen/logrus"
)

// Decision records. The first decision of each kind is logged at Info with
// where the request came from and what it asked for. Later decisions of the
// same kind are counted and logged at Debug, and a summary line per kind at
// Info reports the count once per window. This keeps the default log level
// showing every caller that passes or fails a check, without one line per
// request of a polling client.

const (
	// decisionRecordWindow is how often a summary of the repeated decisions
	// is logged.
	decisionRecordWindow = 5 * time.Minute
	// decisionRecordCapacity is the number of kinds of decisions remembered.
	// When it is full, the kind seen least recently is forgotten after its
	// summary is logged.
	decisionRecordCapacity = 4096
	// The window and the capacity as the permission document writes them.
	decisionRecordWindowText   = "5 minutes"
	decisionRecordCapacityText = "4096"

	// Limits of the logged values that a client sets freely.
	decisionMaxUserAgent    = 256
	decisionMaxForwardedFor = 256
	decisionMaxForwardedBy  = 128
	decisionMaxPath         = 512
	decisionMaxReason       = 512
	decisionMaxCheck        = 512
	decisionMaxGroups       = 512
	// The largest limit, as the permission document writes it.
	decisionMaxLengthText = "512"

	decisionMessage        = "API access decision"
	decisionSummaryMessage = "API access decision summary"

	// Values of the field "record".
	decisionRecordFirstSeen = "first-seen"
	decisionRecordRepeat    = "repeat"
	decisionRecordSummary   = "summary"

	// Values of the field "flush" of a summary.
	decisionFlushWindow   = "window"
	decisionFlushEviction = "eviction"
	decisionFlushShutdown = "shutdown"
)

// headerForwardedBy names the node of the longhorn-manager that forwarded a
// request to another longhorn-manager in disabled mode, where no delegation
// is sent. In the other modes the authentication removes it, so that a
// record names a forwarding node only from a trusted delegation.
const headerForwardedBy = "X-Longhorn-Forwarded-By"

type peerAddressKey struct{}

// WithPeerAddress keeps the network address of the client in the request
// context, for the decision records. Put it outside of every handler that
// changes the remote address of the request, such as one that copies
// X-Forwarded-For into it.
func WithPeerAddress(next http.Handler) http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		ctx := context.WithValue(req.Context(), peerAddressKey{}, req.RemoteAddr)
		next.ServeHTTP(rw, req.WithContext(ctx))
	})
}

// peerAddressOf returns the network address of the client. Without
// WithPeerAddress, it is the remote address of the request as it is now.
func peerAddressOf(req *http.Request) string {
	if peer, ok := req.Context().Value(peerAddressKey{}).(string); ok {
		return peer
	}
	return req.RemoteAddr
}

// decisionKey is the kind of a decision. A request without an authenticated
// caller is told apart by the host of its peer address.
type decisionKey struct {
	role    string
	caller  string
	peer    string
	route   string
	check   string
	verdict string
	reason  string
}

// decisionTally is what is remembered of one kind of decision.
type decisionTally struct {
	key decisionKey
	// seen tells that the kind occurred in the current window.
	seen bool
	// count is the number of repeats in the current window, first and last
	// the times of the first and the last of them, and sample the fields of
	// the last.
	count       int
	first, last time.Time
	sample      logrus.Fields

	element *clist.Element
}

// decisionRecorder logs the decisions of the REST API auth.
type decisionRecorder struct {
	logger   logrus.FieldLogger
	now      func() time.Time
	window   time.Duration
	capacity int

	mu sync.Mutex
	// tallies are kept in the order they were last seen, latest first.
	tallies map[decisionKey]*decisionTally
	order   *clist.List
}

func newDecisionRecorder(logger logrus.FieldLogger) *decisionRecorder {
	return &decisionRecorder{
		logger:   logger,
		now:      time.Now,
		window:   decisionRecordWindow,
		capacity: decisionRecordCapacity,
		tallies:  map[decisionKey]*decisionTally{},
		order:    clist.New(),
	}
}

// record logs one decision: at Info when it is the first of its kind, at
// Debug otherwise.
func (r *decisionRecorder) record(mode AuthMode, d authDecision) {
	key, fields := decisionFieldsOf(mode, d)
	// The fields of a repeat become the sample of its summary, which another
	// goroutine reads. They must not change once count has them.
	fields["record"] = decisionRecordRepeat

	r.mu.Lock()
	first := r.count(key, fields)
	if first {
		// Only a repeat is kept, so these fields are still ours.
		fields["record"] = decisionRecordFirstSeen
		r.logger.WithFields(fields).Info(decisionMessage)
	}
	r.mu.Unlock()

	if !first {
		r.logger.WithFields(fields).Debug(decisionMessage)
	}
}

// count remembers a decision and reports whether it is the first of its
// kind. The fields of a repeat are kept as they are. The caller holds r.mu.
func (r *decisionRecorder) count(key decisionKey, fields logrus.Fields) bool {
	if tally, ok := r.tallies[key]; ok {
		now := r.now()
		if tally.count == 0 {
			tally.first = now
		}
		tally.count++
		tally.last = now
		tally.seen = true
		tally.sample = fields
		r.order.MoveToFront(tally.element)
		return false
	}

	for len(r.tallies) >= r.capacity {
		oldest := r.order.Back().Value.(*decisionTally)
		if summary := r.summaryOf(oldest, decisionFlushEviction); summary != nil {
			r.logger.WithFields(summary).Info(decisionSummaryMessage)
		}
		r.forget(oldest)
	}
	tally := &decisionTally{key: key, seen: true}
	tally.element = r.order.PushFront(tally)
	r.tallies[key] = tally
	return true
}

// flush logs the summary of every kind repeated in the window that ends now
// and starts a new window. A kind that did not occur in the whole window is
// forgotten, so that it is first seen again when it comes back.
func (r *decisionRecorder) flush(reason string) {
	var summaries []logrus.Fields
	r.mu.Lock()
	for element := r.order.Back(); element != nil; {
		tally := element.Value.(*decisionTally)
		element = element.Prev()

		if !tally.seen {
			r.forget(tally)
			continue
		}
		if summary := r.summaryOf(tally, reason); summary != nil {
			summaries = append(summaries, summary)
		}
		tally.seen = false
		tally.count = 0
		tally.sample = nil
	}
	r.mu.Unlock()

	// Up to capacity lines: not under the lock that every request takes.
	for _, summary := range summaries {
		r.logger.WithFields(summary).Info(decisionSummaryMessage)
	}
}

// summaryOf returns the fields of the summary of the repeats of tally, or nil
// when there are none. The caller holds r.mu.
func (r *decisionRecorder) summaryOf(tally *decisionTally, reason string) logrus.Fields {
	if tally.count == 0 {
		return nil
	}
	fields := logrus.Fields{}
	for name, value := range tally.sample {
		fields[name] = value
	}
	fields["record"] = decisionRecordSummary
	fields["flush"] = reason
	fields["count"] = tally.count
	fields["first"] = tally.first.UTC().Format(time.RFC3339)
	fields["last"] = tally.last.UTC().Format(time.RFC3339)
	fields["window"] = r.window.String()
	return fields
}

// The caller holds r.mu.
func (r *decisionRecorder) forget(tally *decisionTally) {
	r.order.Remove(tally.element)
	delete(r.tallies, tally.key)
}

// run logs the summaries once per window until ctx is done.
func (r *decisionRecorder) run(ctx context.Context) {
	ticker := time.NewTicker(r.window)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.flush(decisionFlushWindow)
		}
	}
}

// decisionFieldsOf returns the kind of the decision and the fields to log.
// Only the headers named here are read: none of them carries a credential.
func decisionFieldsOf(mode AuthMode, d authDecision) (decisionKey, logrus.Fields) {
	key := decisionKey{
		role:  d.role,
		route: d.route,
		// A check can hold an object name from the request.
		check:   truncateForLog(d.check, decisionMaxCheck),
		verdict: d.verdict,
		reason:  truncateForLog(d.reason, decisionMaxReason),
	}
	fields := logrus.Fields{
		"mode":    string(mode),
		"route":   key.route,
		"check":   key.check,
		"verdict": key.verdict,
	}
	if key.reason != "" {
		fields["reason"] = key.reason
	}
	if key.role != "" {
		fields["role"] = key.role
	}
	if len(d.headers) > 0 {
		fields["delegationHeaders"] = truncateForLog(strings.Join(d.headers, ","), decisionMaxGroups)
	}
	if d.caller != nil {
		key.caller = d.caller.GetName()
		fields["caller"] = key.caller
		if groups := d.caller.GetGroups(); len(groups) > 0 {
			fields["groups"] = truncateForLog(strings.Join(groups, ","), decisionMaxGroups)
		}
	}
	req := d.req
	if req == nil {
		return key, fields
	}

	// The source is the client, which for a delegated request is the client
	// of the manager that forwarded it.
	peer, forwardedFor, forwardedBy, userAgent := peerAddressOf(req), forwardedForOf(req), req.Header.Get(headerForwardedBy), req.UserAgent()
	if d.delegated != nil {
		claim := d.delegated.claim
		fields["forwarderPeer"] = peer
		fields["forwardedByVerified"] = d.delegated.nodeVerified
		fields["entryMode"] = truncateForLog(string(claim.Mode), decisionMaxForwardedBy)
		peer, forwardedFor, forwardedBy, userAgent = claim.Peer, claim.ForwardedFor, claim.Node, claim.UserAgent
	}
	if d.caller == nil {
		key.peer = hostOf(peer)
	}
	fields["method"] = req.Method
	fields["path"] = truncateForLog(requestPathOf(req), decisionMaxPath)
	if peer != "" {
		fields["peer"] = truncateForLog(peer, decisionMaxPath)
	}
	if forwardedFor != "" {
		fields["forwardedFor"] = truncateForLog(forwardedFor, decisionMaxForwardedFor)
	}
	if forwardedBy != "" {
		fields["forwardedBy"] = truncateForLog(forwardedBy, decisionMaxForwardedBy)
	}
	if userAgent != "" {
		fields["userAgent"] = truncateForLog(userAgent, decisionMaxUserAgent)
	}
	return key, fields
}

// requestPathOf returns the path of the request with its action. Nothing else
// of the query is logged.
func requestPathOf(req *http.Request) string {
	path := req.URL.Path
	if action := req.URL.Query().Get(routeActionQuery); action != "" {
		path += "?" + routeActionQuery + "=" + action
	}
	return path
}

// forwardedForOf joins every X-Forwarded-For header of the request.
func forwardedForOf(req *http.Request) string {
	return strings.Join(req.Header.Values("X-Forwarded-For"), ", ")
}

// hostOf returns the host of an address that may carry a port, so that the
// connections of one client are one peer.
func hostOf(address string) string {
	if host, _, err := net.SplitHostPort(address); err == nil {
		return host
	}
	return address
}

// truncateForLog cuts value to at most limit bytes, without splitting a UTF-8
// sequence, and marks the cut.
func truncateForLog(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	const marker = "...(truncated)"
	cut := limit - len(marker)
	for cut > 0 && !isRuneStart(value[cut]) {
		cut--
	}
	return value[:cut] + marker
}

func isRuneStart(b byte) bool {
	return b&0xC0 != 0x80
}
