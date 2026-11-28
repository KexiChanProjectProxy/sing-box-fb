package reporter

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/sing-box/internal/paneladapter/contract"
)

func writeProblem(w http.ResponseWriter, status int, code, title string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	data, _ := json.Marshal(contract.ProblemDetails{Code: code, Title: title})
	_, _ = w.Write(data)
}

// A report the panel rejects (here: a user it no longer considers eligible)
// moves to the quarantine with its body, and the next window is sent.
func TestReportNow_PanelRejectionQuarantinesAndUnblocks(t *testing.T) {
	store := newTestStore(t)
	tracker := newTestTracker()
	calls := 0
	server := mockPanelServer(t, func(w http.ResponseWriter, req *http.Request) {
		calls++
		if calls == 1 {
			writeProblem(w, http.StatusUnprocessableEntity, "VALIDATION_FAILED", "Validation failed")
			return
		}
		w.WriteHeader(http.StatusCreated)
	})
	r := NewReporter(newTestClient(t, server.URL), store, tracker, testNodeID)
	start := time.Date(2026, 11, 2, 15, 58, 28, 0, time.UTC)
	now := start.Add(time.Minute)
	r.reportStartTime = start
	r.now = func() time.Time { return now }

	addClockTestBytes(t, tracker, 2016)
	if err := r.ReportNow(context.Background()); err != nil {
		t.Fatalf("rejection must not fail the cycle: %v", err)
	}
	st := store.State()
	if len(st.PendingReports) != 0 || len(st.QuarantinedReports) != 1 {
		t.Fatalf("pending=%d quarantined=%d", len(st.PendingReports), len(st.QuarantinedReports))
	}
	q := st.QuarantinedReports[0]
	if !strings.HasPrefix(q.Reason, "panel_rejected: ") || q.Report == nil || q.Report.Records[0].DownloadBytes != 2016 {
		t.Fatalf("quarantine lost reason or bytes: %+v", q)
	}

	now = now.Add(time.Minute)
	addClockTestBytes(t, tracker, 4096)
	if err := r.ReportNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || len(store.State().PendingReports) != 0 {
		t.Fatalf("next window was not sent: calls=%d", calls)
	}
}

// Errors that do not come from the panel itself are retried, never
// quarantined: a proxy 502, a 404 page without a panel code, a 401.
func TestReportNow_NonPanelErrorsStayQueued(t *testing.T) {
	cases := map[string]http.HandlerFunc{
		"502 proxy page": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("<html>bad gateway</html>"))
		},
		"404 without code": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("404 page not found"))
		},
		"500 internal": func(w http.ResponseWriter, _ *http.Request) {
			writeProblem(w, http.StatusInternalServerError, "INTERNAL_ERROR", "Internal error")
		},
		"401": func(w http.ResponseWriter, _ *http.Request) {
			writeProblem(w, http.StatusUnauthorized, "UNAUTHORIZED", "Unauthorized")
		},
	}
	for name, handler := range cases {
		t.Run(name, func(t *testing.T) {
			store := newTestStore(t)
			tracker := newTestTracker()
			server := mockPanelServer(t, handler)
			r := NewReporter(newTestClient(t, server.URL), store, tracker, testNodeID)
			addClockTestBytes(t, tracker, 1024)
			if err := r.ReportNow(context.Background()); err == nil {
				t.Fatal("expected unacknowledged report error")
			}
			st := store.State()
			if len(st.PendingReports) != 1 || len(st.QuarantinedReports) != 0 {
				t.Fatalf("pending=%d quarantined=%d", len(st.PendingReports), len(st.QuarantinedReports))
			}
		})
	}
}

// During an outage every cycle journals its own short window. When the
// panel is back the whole backlog is sent, oldest first, and nothing ends
// up with a window too long for the panel.
func TestReportNow_OutageQueuesShortWindowsAndDrainsInOrder(t *testing.T) {
	store := newTestStore(t)
	tracker := newTestTracker()
	down := true
	var sent []contract.TrafficReport
	server := mockPanelServer(t, func(w http.ResponseWriter, req *http.Request) {
		if down {
			write503Response(w)
			return
		}
		var report contract.TrafficReport
		if err := json.NewDecoder(req.Body).Decode(&report); err != nil {
			t.Error(err)
		}
		sent = append(sent, report)
		w.WriteHeader(http.StatusCreated)
	})
	r := NewReporter(newTestClient(t, server.URL), store, tracker, testNodeID)
	start := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	now := start
	r.reportStartTime = start
	r.now = func() time.Time { return now }

	const cycles = 10
	for i := 0; i < cycles; i++ {
		now = now.Add(time.Minute)
		addClockTestBytes(t, tracker, 1000)
		if err := r.ReportNow(context.Background()); err == nil {
			t.Fatal("expected error while panel is down")
		}
	}
	if got := len(store.State().PendingReports); got != cycles {
		t.Fatalf("expected %d queued windows, got %d", cycles, got)
	}
	down = false
	now = now.Add(time.Minute)
	if err := r.ReportNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(sent) != cycles || len(store.State().PendingReports) != 0 || len(store.State().QuarantinedReports) != 0 {
		t.Fatalf("sent=%d pending=%d quarantined=%d", len(sent), len(store.State().PendingReports), len(store.State().QuarantinedReports))
	}
	var total int64
	for i, report := range sent {
		if invalidWindowReason(&report) != "" {
			t.Fatalf("window %d invalid: %s to %s", i, report.StartedAt, report.EndedAt)
		}
		if i > 0 && !report.StartedAt.Equal(sent[i-1].EndedAt) {
			t.Fatalf("window %d not contiguous or out of order", i)
		}
		for _, record := range report.Records {
			total += record.DownloadBytes
		}
	}
	if total != cycles*1000 {
		t.Fatalf("expected %d bytes, got %d", cycles*1000, total)
	}
}

// One cycle sends a bounded number of queued reports, so a long backlog
// cannot stretch the next window.
func TestDrain_BoundedPerCycle(t *testing.T) {
	store := newTestStore(t)
	tracker := newTestTracker()
	down := true
	calls := 0
	server := mockPanelServer(t, func(w http.ResponseWriter, _ *http.Request) {
		if down {
			write503Response(w)
			return
		}
		calls++
		w.WriteHeader(http.StatusCreated)
	})
	r := NewReporter(newTestClient(t, server.URL), store, tracker, testNodeID)
	start := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	now := start
	r.reportStartTime = start
	r.now = func() time.Time { return now }
	for i := 0; i < maxReportsPerDrain+5; i++ {
		now = now.Add(time.Second)
		addClockTestBytes(t, tracker, 10)
		_ = r.ReportNow(context.Background())
	}
	down = false
	if err := r.Recovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != maxReportsPerDrain || len(store.State().PendingReports) != 5 {
		t.Fatalf("calls=%d left=%d", calls, len(store.State().PendingReports))
	}
	if err := r.Recovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.State().PendingReports) != 0 {
		t.Fatal("backlog not drained on the next cycle")
	}
}

// A body the panel keeps failing on with its own 500 is retried, but the
// reports behind it still go through.
func TestDrain_PanelInternalErrorDoesNotBlockLaterReports(t *testing.T) {
	store := newTestStore(t)
	tracker := newTestTracker()
	down := true
	var poisonKey string
	accepted := 0
	server := mockPanelServer(t, func(w http.ResponseWriter, req *http.Request) {
		key := req.Header.Get("Idempotency-Key")
		if down {
			if poisonKey == "" {
				poisonKey = key
			}
			write503Response(w)
			return
		}
		if key == poisonKey {
			writeProblem(w, http.StatusInternalServerError, "INTERNAL_ERROR", "Internal error")
			return
		}
		accepted++
		w.WriteHeader(http.StatusCreated)
	})
	r := NewReporter(newTestClient(t, server.URL), store, tracker, testNodeID)
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	r.reportStartTime = now
	r.now = func() time.Time { return now }
	for i := 0; i < 3; i++ {
		now = now.Add(time.Minute)
		addClockTestBytes(t, tracker, 100)
		_ = r.ReportNow(context.Background())
	}
	down = false
	if err := r.Recovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	st := store.State()
	if accepted != 2 || len(st.PendingReports) != 1 || st.PendingReports[0].IdempotencyKey != poisonKey || len(st.QuarantinedReports) != 0 {
		t.Fatalf("accepted=%d pending=%d", accepted, len(st.PendingReports))
	}
}

// A stalled panel cannot hold a cycle open: the send is cut off and the
// report stays queued.
func TestDrain_StalledSendIsCutOff(t *testing.T) {
	store := newTestStore(t)
	tracker := newTestTracker()
	release := make(chan struct{})
	server := mockPanelServer(t, func(w http.ResponseWriter, req *http.Request) {
		select {
		case <-release:
		case <-req.Context().Done():
		}
	})
	defer close(release)
	r := NewReporter(newTestClient(t, server.URL), store, tracker, testNodeID)
	addClockTestBytes(t, tracker, 100)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	started := time.Now()
	if err := r.ReportNow(ctx); err == nil {
		t.Fatal("expected stalled send to fail")
	}
	if time.Since(started) > 5*time.Second {
		t.Fatal("stalled send was not cut off")
	}
	if len(store.State().PendingReports) != 1 {
		t.Fatal("stalled report left the queue")
	}
}
