// Package reporter implements traffic report batching, durable retry,
// and idempotency for the sing-box panel adapter.
//
// Every cycle the Reporter journals the non-zero traffic deltas from the
// tracker as one report in the state store's queue BEFORE sending (so live
// counters can be safely reset), then POSTs the queue oldest first with
// stable idempotency keys. A report leaves the queue when the panel accepts
// it. Outages, throttling and proxy errors keep it queued for retry; a report
// the panel rejects, or one without a usable body, moves to the quarantine
// for operator review instead of blocking the reports behind it.
//
// Retries reuse the same idempotency key and body so the panel can
// deduplicate safely. Recovery after restart sends the journaled queue.
package reporter

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/sagernet/sing-box/internal/paneladapter/client"
	"github.com/sagernet/sing-box/internal/paneladapter/contract"
	"github.com/sagernet/sing-box/internal/paneladapter/state"
	"github.com/sagernet/sing-box/internal/paneladapter/traffic"
	"github.com/sagernet/sing-box/log"
	E "github.com/sagernet/sing/common/exceptions"
)

// ---------------------------------------------------------------------------
// Options
// ---------------------------------------------------------------------------

// Option configures a Reporter.
type Option func(*Reporter)

// WithSkipEmpty sets whether reports with zero records are skipped.
// Default is true.
func WithSkipEmpty(skip bool) Option {
	return func(r *Reporter) {
		r.skipEmpty = skip
	}
}

// WithLogger sets the logger for the reporter.
func WithLogger(l log.ContextLogger) Option {
	return func(r *Reporter) {
		r.logger = l
	}
}

// WithConfigRevision sets the configuration revision to include in reports.
func WithConfigRevision(rev string) Option {
	return func(r *Reporter) {
		r.configRevision = rev
	}
}

// ---------------------------------------------------------------------------
// Reporter
// ---------------------------------------------------------------------------

// Reporter stages traffic deltas, persists pending reports, and sends
// them to the panel with stable idempotency keys and durable retry.
type Reporter struct {
	// mu serializes report cycles: the traffic loop and the binary-update
	// path can both run one, and overlapping cycles would journal
	// overlapping windows.
	mu    sync.Mutex
	revMu sync.Mutex

	client          *client.Client
	store           *state.Store
	tracker         *traffic.Tracker
	nodeID          string
	skipEmpty       bool
	logger          log.ContextLogger
	configRevision  string
	reportStartTime time.Time
	now             func() time.Time

	// justStaged is the window journaled in this cycle, whose first send is
	// not counted as a retry.
	justStaged pendingID
}

// NewReporter creates a traffic reporter.
func NewReporter(c *client.Client, store *state.Store, tracker *traffic.Tracker, nodeID string, opts ...Option) *Reporter {
	r := &Reporter{
		client:    c,
		store:     store,
		tracker:   tracker,
		nodeID:    nodeID,
		skipEmpty: true,
		logger:    log.NewNOPFactory().Logger(),
		now:       time.Now,
	}
	r.reportStartTime = time.Now().UTC()
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// SetConfigRevision updates the configuration revision included in traffic reports.
func (r *Reporter) SetConfigRevision(rev string) {
	r.revMu.Lock()
	r.configRevision = rev
	r.revMu.Unlock()
}

func (r *Reporter) currentConfigRevision() string {
	r.revMu.Lock()
	defer r.revMu.Unlock()
	return r.configRevision
}

// Drain limits keep one report cycle short after a long outage or with a
// stalled panel. A window spans the report interval (at most four minutes)
// plus the previous cycle, so the cycle must end well inside one minute for
// the next window to stay within the panel's five-minute limit.
const (
	maxReportsPerDrain = 200
	drainBudget        = 45 * time.Second
	sendTimeout        = 20 * time.Second
)

// ReportNow journals the traffic seen since the previous window and then
// sends the queue of unacknowledged reports, oldest first.
//
// A new window is journaled every cycle, even while older reports are still
// unacknowledged. A queue that the panel cannot take therefore never stretches
// the next window past five minutes, and it never blocks newer traffic.
func (r *Reporter) ReportNow(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	stageErr := r.stage(ctx)
	drainErr, saveErr := r.drain(ctx)
	return E.Errors(stageErr, drainErr, saveErr)
}

// Flush journals the final live deltas and tries the queue once more. Reports
// it cannot send stay journaled and are replayed after the next start.
func (r *Reporter) Flush(ctx context.Context) error {
	return r.ReportNow(ctx)
}

// Recovery sends the reports journaled before a restart, keeping their
// idempotency keys and bodies. It returns an error only when the outcome
// cannot be saved; reports the panel cannot take yet stay queued.
func (r *Reporter) Recovery(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, saveErr := r.drain(ctx)
	return saveErr
}

// stage journals the live counters as one report window and resets them.
// When journaling fails the counters and the window start are left as they
// were, so no bytes are lost; the next window then covers both.
func (r *Reporter) stage(ctx context.Context) error {
	now := r.now().UTC()
	report := r.tracker.StageForReport(r.reportStartTime, now, r.currentConfigRevision())

	if r.skipEmpty && len(report.Records) == 0 {
		r.reportStartTime = now
		return nil
	}

	bodyHash, err := computeBodyHash(report)
	if err != nil {
		return E.Cause(err, "compute report body hash")
	}

	idempotencyKey := makeIdempotencyKey(r.nodeID, r.reportStartTime, bodyHash)
	pending := state.PendingReport{
		IdempotencyKey: idempotencyKey, BodyHash: bodyHash,
		StartedAt: r.reportStartTime, EndedAt: now, Report: report,
	}
	if reason := invalidWindowReason(report); reason != "" {
		if err := r.store.UpdateAndSave(func(st *state.State) {
			st.QuarantinedReports = append(st.QuarantinedReports, state.QuarantinedReport{
				PendingReport: pending, Reason: reason, QuarantinedAt: now,
			})
		}); err != nil {
			return E.Cause(err, "preserve traffic with invalid window")
		}
		r.tracker.ConfirmJournaled()
		r.tracker.ResetLiveCountersWhenJournaled()
		r.reportStartTime = now
		r.logger.ErrorContext(ctx, "reporter: quarantined traffic with invalid window; operator review required: ", reason)
		return E.New("traffic window quarantined: ", reason)
	}

	if err := r.store.UpdateAndSave(func(st *state.State) {
		st.PendingReports = append(st.PendingReports, pending)
	}); err != nil {
		return E.Cause(err, "persist pending report")
	}

	r.tracker.ConfirmJournaled()
	r.tracker.ResetLiveCountersWhenJournaled()
	r.reportStartTime = now
	r.justStaged = idOf(pending)
	return nil
}

// sendOutcome is what the panel's answer means for a queued report.
type sendOutcome int

const (
	// sendAccepted: the panel stored the report, or already had it.
	sendAccepted sendOutcome = iota
	// sendRetry: the panel or the path to it failed; send again later.
	sendRetry
	// sendRejected: the panel answered that it will never take this body.
	sendRejected
	// sendRetrySkip: the panel itself answered with a server error for this
	// body. Retry it later, but go on with the reports behind it, so one body
	// the panel fails on never holds up the rest of the queue.
	sendRetrySkip
)

// panelRejectionCodes are the panel's ProblemDetails codes that say a report
// body will never be accepted as it is.
var panelRejectionCodes = map[string]bool{
	"VALIDATION_FAILED":    true,
	"NOT_FOUND":            true,
	"CONFLICT":             true,
	"IDEMPOTENCY_CONFLICT": true,
	"PAYLOAD_TOO_LARGE":    true,
}

// classifySend sorts a ReportTraffic error. Only a rejection the panel itself
// gave (a 4xx with one of panelRejectionCodes) sets a report aside; proxy
// pages, outages, throttling and credential problems are retried, so a broken
// path to the panel never quarantines traffic.
func classifySend(err error) sendOutcome {
	if err == nil {
		return sendAccepted
	}
	var respErr *client.ResponseError
	if !errors.As(err, &respErr) {
		return sendRetry
	}
	switch respErr.StatusCode {
	case http.StatusBadRequest, http.StatusNotFound, http.StatusConflict,
		http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		if panelRejectionCodes[respErr.Code] {
			return sendRejected
		}
	case http.StatusInternalServerError:
		if respErr.Code == "INTERNAL_ERROR" {
			return sendRetrySkip
		}
	}
	return sendRetry
}

type pendingID struct {
	key       string
	bodyHash  string
	startedAt int64
}

func idOf(pr state.PendingReport) pendingID {
	return pendingID{key: pr.IdempotencyKey, bodyHash: pr.BodyHash, startedAt: pr.StartedAt.UnixNano()}
}

// drain sends queued reports oldest first and saves the outcome once.
//
// Accepted reports leave the queue. Reports the panel rejected, reports whose
// body was never journaled (written by adapters before 2026-10-04) or does not
// match its hash, and reports with an invalid window move to the quarantine
// with the reason, so one poison report never blocks the queue. The first
// retryable failure stops sending for this cycle and keeps the order.
//
// The first result describes reports left unsent; the second is a failure to
// save the outcome, after which accepted reports are replayed, which the panel
// answers as a duplicate.
func (r *Reporter) drain(ctx context.Context) (sendErr, saveErr error) {
	pendings := r.store.State().PendingReports
	if len(pendings) == 0 {
		return nil, nil
	}

	now := r.now().UTC()
	drainCtx, cancelDrain := context.WithTimeout(ctx, drainBudget)
	defer cancelDrain()
	accepted := make(map[pendingID]bool)
	retried := make(map[pendingID]bool)
	quarantinedIDs := make(map[pendingID]bool)
	var quarantined []state.QuarantinedReport
	quarantine := func(pr state.PendingReport, reason string) {
		quarantinedIDs[idOf(pr)] = true
		quarantined = append(quarantined, state.QuarantinedReport{PendingReport: pr, Reason: reason, QuarantinedAt: now})
		r.logger.ErrorContext(ctx, "reporter: quarantined traffic report ", pr.IdempotencyKey,
			" (", pr.StartedAt.Format(time.RFC3339), " to ", pr.EndedAt.Format(time.RFC3339), "); operator review required: ", reason)
	}

	var holdErr, skipErr error
	sent := 0
	for _, pr := range pendings {
		report, reason := pendingBody(pr)
		if reason != "" {
			quarantine(pr, reason)
			continue
		}
		if holdErr != nil {
			continue
		}
		if err := drainCtx.Err(); err != nil {
			holdErr = E.Cause(err, "send budget for this cycle used")
			continue
		}
		if sent >= maxReportsPerDrain {
			holdErr = E.New("send budget for this cycle used")
			continue
		}
		sent++
		sendCtx, cancelSend := context.WithTimeout(drainCtx, sendTimeout)
		err := r.client.ReportTraffic(sendCtx, report, pr.IdempotencyKey)
		cancelSend()
		switch classifySend(err) {
		case sendAccepted:
			accepted[idOf(pr)] = true
		case sendRejected:
			quarantine(pr, "panel_rejected: "+err.Error())
		case sendRetrySkip:
			retried[idOf(pr)] = true
			skipErr = err
			r.logger.WarnContext(ctx, "reporter: panel failed on traffic report ", pr.IdempotencyKey, ", trying the next one: ", err)
		default:
			retried[idOf(pr)] = true
			holdErr = err
			r.logger.WarnContext(ctx, "reporter: retryable error sending traffic report ", pr.IdempotencyKey, ": ", err)
		}
	}

	var remaining int
	saveErr = r.store.UpdateAndSave(func(st *state.State) {
		kept := make([]state.PendingReport, 0, len(st.PendingReports))
		for _, pr := range st.PendingReports {
			id := idOf(pr)
			if accepted[id] || quarantinedIDs[id] {
				continue
			}
			if retried[id] && id != r.justStaged {
				pr.RetryCount++
			}
			kept = append(kept, pr)
		}
		st.PendingReports = kept
		st.QuarantinedReports = append(st.QuarantinedReports, quarantined...)
		remaining = len(kept)
	})
	r.justStaged = pendingID{}
	if saveErr != nil {
		return nil, E.Cause(saveErr, "save traffic report queue")
	}
	if len(accepted) > 0 && len(pendings) > 1 {
		r.logger.InfoContext(ctx, "reporter: sent ", len(accepted), " queued traffic report(s), ", remaining, " left")
	}
	if remaining > 0 {
		cause := holdErr
		if cause == nil {
			cause = skipErr
		}
		return E.Cause(cause, remaining, " traffic report(s) remain unacknowledged"), nil
	}
	return nil, nil
}

// pendingBody returns the journaled body of a queued report, or the reason it
// cannot be sent as it is.
func pendingBody(pr state.PendingReport) (*contract.TrafficReport, string) {
	if pr.Report == nil {
		return nil, "body_unavailable"
	}
	hash, err := computeBodyHash(pr.Report)
	if err != nil || hash != pr.BodyHash {
		return nil, "body_hash_mismatch"
	}
	if reason := invalidWindowReason(pr.Report); reason != "" {
		return nil, reason
	}
	return pr.Report, ""
}

// Match the panel's positive, at-most-five-minute wire window contract. Never
// invent timestamps to make historical bytes billable after a clock jump.
func invalidWindowReason(report *contract.TrafficReport) string {
	if !report.EndedAt.After(report.StartedAt) {
		return "non_positive_window"
	}
	if report.EndedAt.Sub(report.StartedAt) > 5*time.Minute {
		return "window_exceeds_five_minutes"
	}
	return ""
}

// ---------------------------------------------------------------------------
// Idempotency key
// ---------------------------------------------------------------------------

// makeIdempotencyKey creates a stable key scoped by (nodeID, windowStart, bodyHash).
func makeIdempotencyKey(nodeID string, windowStart time.Time, bodyHash string) string {
	return fmt.Sprintf("tr_%s_%s_%s", nodeID, windowStart.Format(time.RFC3339), bodyHash[:8])
}

// computeBodyHash returns a hex-encoded SHA-256 hash of the report body.
func computeBodyHash(report *contract.TrafficReport) (string, error) {
	data, err := json.Marshal(report)
	if err != nil {
		return "", E.Cause(err, "marshal report for hashing")
	}
	h := sha256.Sum256(data)
	return fmt.Sprintf("%x", h), nil
}
