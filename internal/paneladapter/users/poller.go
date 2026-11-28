// Package users implements the per-inbound user polling/apply state machine
// for the sing-box panel adapter. It fetches user snapshots from the panel
// API, validates them, converts credentials, and applies them to the
// running inbound via Box.ReplaceInboundUsers.
//
// The Poller is synchronous — it does not start goroutines or timers.
// The runtime Manager (T8) calls PollInbound on each poll tick.
package users

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"unicode"
	"unicode/utf8"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/internal/paneladapter/client"
	"github.com/sagernet/sing-box/internal/paneladapter/contract"
	"github.com/sagernet/sing-box/internal/paneladapter/state"
	"github.com/sagernet/sing-box/log"

	E "github.com/sagernet/sing/common/exceptions"
)

// ---------------------------------------------------------------------------
// UserFetcher — abstraction for testability
// ---------------------------------------------------------------------------

// UserFetcher abstracts the panel client operations needed by the Poller.
// The production implementation is *client.Client.
type UserFetcher interface {
	// FetchUsers retrieves the user list for an inbound from the panel.
	// Returns (snapshot, newETag, error). On 304, returns client.ErrNotModified.
	FetchUsers(ctx context.Context, inboundID, etag, appliedConfigRev string) (*contract.UserSnapshot, string, error)
}

// Compile-time check that *client.Client satisfies UserFetcher.
var _ UserFetcher = (*client.Client)(nil)

// ---------------------------------------------------------------------------
// UserReplacer — abstraction for testability
// ---------------------------------------------------------------------------

// UserReplacer abstracts the Box.ReplaceInboundUsers operation.
type UserReplacer interface {
	// ReplaceInboundUsers replaces the managed user set for an inbound by tag.
	ReplaceInboundUsers(tag string, users []adapter.ManagedUser) error
}

// ---------------------------------------------------------------------------
// Option — functional options for Poller
// ---------------------------------------------------------------------------

// Option configures a Poller during construction.
type Option func(*Poller)

// ---------------------------------------------------------------------------
// Poller
// ---------------------------------------------------------------------------

// Poller implements the per-inbound user polling/apply state machine.
// It is called synchronously by the runtime Manager on each user-poll tick.
type Poller struct {
	fetcher       UserFetcher
	store         *state.Store
	box           UserReplacer
	logger        log.ContextLogger
	configRefetch atomic.Bool
}

// NewPoller creates a user polling/apply state machine.
func NewPoller(fetcher UserFetcher, s *state.Store, box UserReplacer, logger log.ContextLogger, opts ...Option) *Poller {
	p := &Poller{
		fetcher: fetcher,
		store:   s,
		box:     box,
		logger:  logger,
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// MarkConfigRefetch sets a flag to trigger config refetch.
func (p *Poller) MarkConfigRefetch() {
	p.configRefetch.Store(true)
}

// NeedsConfigRefetch checks and clears the config refetch flag.
func (p *Poller) NeedsConfigRefetch() bool {
	return p.configRefetch.Swap(false)
}

// PollInbound fetches and applies users for one managed inbound.
//
// The configRevision parameter is the currently applied configuration
// revision, used to detect revision conflicts.
func (p *Poller) PollInbound(ctx context.Context, inboundID string, managedInbound contract.ManagedInbound, configRevision string) error {
	// Step 1: Get current inbound state from store.
	curState := p.store.State()
	ibState, hasPrev := curState.Inbounds[inboundID]
	etag := ibState.UserETag
	prevRevision := ibState.UserRevision

	// Step 2: Check if protocol is supported.
	if !contract.IsSupportedProtocol(managedInbound.Protocol) {
		if err := p.setInboundStatus(inboundID, string(contract.UserLoadStatusUnsupportedProto)); err != nil {
			return E.Cause(err, "persist unsupported protocol status")
		}
		p.logger.DebugContext(ctx, "unsupported protocol for inbound ", inboundID, ": ", managedInbound.Protocol)
		return nil
	}

	if managedInbound.UserApplyPolicy == contract.ApplyOnUserNone {
		if err := p.setInboundStatus(inboundID, string(contract.UserLoadStatusOK)); err != nil {
			return E.Cause(err, "persist single-user inbound status")
		}
		p.logger.DebugContext(ctx, "single-user inbound skips managed user replacement for ", inboundID)
		return nil
	}

	// Step 3: Check apply policy — only hot_reload_users is supported in v1.
	if managedInbound.UserApplyPolicy != contract.ApplyOnUserHotReloadUsers {
		if err := p.setInboundStatus(inboundID, string(contract.UserLoadStatusApplyFailed)); err != nil {
			return E.Cause(err, "persist unsupported user apply policy status")
		}
		p.logger.DebugContext(ctx, "unsupported user_apply_policy for inbound ", inboundID, ": ", managedInbound.UserApplyPolicy)
		return E.New("unsupported user_apply_policy: ", managedInbound.UserApplyPolicy)
	}

	// Step 4: Call fetcher.FetchUsers.
	snapshot, newETag, err := p.fetcher.FetchUsers(ctx, inboundID, etag, configRevision)
	if err != nil {
		// Step 7/8: Handle errors.
		return p.handleFetchError(ctx, inboundID, err, hasPrev, prevRevision)
	}

	// Step 5: On 304 (ErrNotModified) — handled by fetcher returning ErrNotModified,
	// which is caught in handleFetchError. If we reach here, we have a 200 response.

	// Step 6: Validate the snapshot.
	if err := p.validateSnapshot(snapshot, inboundID, managedInbound, configRevision); err != nil {
		// Validation failure — check if it's a revision conflict.
		if errors.Is(err, errRevisionConflict) {
			p.MarkConfigRefetch()
			if persistErr := p.setInboundStatus(inboundID, string(contract.UserLoadStatusRevisionConflict)); persistErr != nil {
				return E.Errors(err, E.Cause(persistErr, "persist revision conflict status"))
			}
			p.logger.WarnContext(ctx, "revision conflict for inbound ", inboundID, ": snapshot config_rev=", snapshot.ConfigurationRevision, " applied=", configRevision)
			return err
		}
		// Other validation errors (node_id/inbound_id/protocol mismatch).
		if persistErr := p.setInboundStatus(inboundID, string(contract.UserLoadStatusApplyFailed)); persistErr != nil {
			return E.Errors(err, E.Cause(persistErr, "persist snapshot validation status"))
		}
		return err
	}

	// Convert users and apply.
	users := convertUsers(snapshot)
	tag := managedInbound.Tag

	if err := p.box.ReplaceInboundUsers(tag, users); err != nil {
		if persistErr := p.setInboundStatus(inboundID, string(contract.UserLoadStatusApplyFailed)); persistErr != nil {
			return E.Errors(E.Cause(err, "replace inbound users"), E.Cause(persistErr, "persist user apply failure status"))
		}
		p.logger.WarnContext(ctx, "replace inbound users failed for ", tag, ": ", err)
		return E.Cause(err, "replace inbound users")
	}

	// Success — update state.
	if err := p.updateInboundState(inboundID, newETag, snapshot.Revision, len(snapshot.Users), string(contract.UserLoadStatusOK)); err != nil {
		return E.Cause(err, "persist applied users")
	}
	p.logger.DebugContext(ctx, "applied ", len(snapshot.Users), " users to inbound ", tag)
	return nil
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

var errRevisionConflict = E.New("configuration revision conflict")

// handleFetchError classifies the fetch error and updates state accordingly.
func (p *Poller) handleFetchError(ctx context.Context, inboundID string, err error, hasPrev bool, prevRevision string) error {
	// Check for 304 NotModified first.
	if errors.Is(err, client.ErrNotModified) {
		// No change — status is ok.
		if persistErr := p.setInboundStatus(inboundID, string(contract.UserLoadStatusOK)); persistErr != nil {
			return E.Errors(err, E.Cause(persistErr, "persist not-modified status"))
		}
		return nil
	}

	// Check for 409 conflict.
	var respErr *client.ResponseError
	if errors.As(err, &respErr) && respErr.StatusCode == 409 {
		p.MarkConfigRefetch()
		if persistErr := p.setInboundStatus(inboundID, string(contract.UserLoadStatusRevisionConflict)); persistErr != nil {
			return E.Errors(err, E.Cause(persistErr, "persist revision conflict status"))
		}
		p.logger.WarnContext(ctx, "409 conflict for inbound ", inboundID)
		return err
	}

	// Transport / 5xx / other retryable errors.
	if hasPrev && prevRevision != "" {
		// Subsequent load — keep old users, mark stale.
		if persistErr := p.setInboundStatus(inboundID, string(contract.UserLoadStatusStale)); persistErr != nil {
			return E.Errors(err, E.Cause(persistErr, "persist stale status"))
		}
		p.logger.WarnContext(ctx, "fetch users failed for inbound ", inboundID, " (stale): ", err)
		return err
	}

	// Initial load failure — fail-closed.
	if persistErr := p.setInboundStatus(inboundID, string(contract.UserLoadStatusEmptyInitialLoad)); persistErr != nil {
		return E.Errors(err, E.Cause(persistErr, "persist initial load failure status"))
	}
	p.logger.WarnContext(ctx, "initial fetch users failed for inbound ", inboundID, " (empty_initial_load): ", err)
	return err
}

// validateSnapshot checks that the snapshot matches expectations.
func (p *Poller) validateSnapshot(snap *contract.UserSnapshot, inboundID string, managedInbound contract.ManagedInbound, configRevision string) error {
	nodeID := p.store.State().Config.NodeID

	if snap.NodeID != "" && snap.NodeID != nodeID {
		return E.New("node_id mismatch: got ", snap.NodeID, ", want ", nodeID)
	}
	if snap.InboundID != inboundID {
		return E.New("inbound_id mismatch: got ", snap.InboundID, ", want ", inboundID)
	}
	if snap.Protocol != managedInbound.Protocol {
		return E.New("protocol mismatch: got ", snap.Protocol, ", want ", managedInbound.Protocol)
	}
	if snap.ConfigurationRevision != configRevision {
		return errRevisionConflict
	}

	// Validate credential types — only password is supported.
	for i, u := range snap.Users {
		if u.Credential.Type != contract.CredentialTypePassword {
			return E.New("users[", i, "]: unsupported credential type: ", u.Credential.Type)
		}
	}

	return nil
}

// convertUsers converts a contract.UserSnapshot to []adapter.ManagedUser.
// ManagedUser.Name is the auth_user routing identity (immutable user_id),
// not the mutable display name.
func convertUsers(snapshot *contract.UserSnapshot) []adapter.ManagedUser {
	users := make([]adapter.ManagedUser, len(snapshot.Users))
	for i, u := range snapshot.Users {
		identity := routingIdentity(u)
		users[i] = adapter.ManagedUser{
			UserID: u.UserID,
			Name:   identity,
			Credential: adapter.ManagedUserCredential{
				UserID:   u.UserID,
				Name:     identity,
				Password: u.Credential.Password,
			},
			DisplayName: sanitizeUserLabel(u.Name, maxUserDisplayNameRunes),
			Tag:         sanitizeUserLabel(u.Tag, maxUserTagRunes),
		}
	}
	return users
}

const (
	maxUserDisplayNameRunes = 256
	maxUserTagRunes         = 64
)

// sanitizeUserLabel trims s, drops control characters and caps it at
// maxRunes. The panel already enforces this; the adapter does not trust it
// for values it writes to the access log.
func sanitizeUserLabel(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var b strings.Builder
	n := 0
	for _, r := range s {
		if unicode.IsControl(r) || r == utf8.RuneError {
			continue
		}
		if n == maxRunes {
			break
		}
		b.WriteRune(r)
		n++
	}
	return strings.TrimSpace(b.String())
}

func routingIdentity(u contract.User) string {
	if u.RuntimeIdentity != nil && u.RuntimeIdentity.Source == contract.UserIdentitySourceUserID {
		if value := strings.TrimSpace(u.RuntimeIdentity.Value); value != "" {
			return value
		}
	}
	if userID := strings.TrimSpace(u.UserID); userID != "" {
		return userID
	}
	return strings.TrimSpace(u.Name)
}

// setInboundStatus updates the UserLoadStatus for an inbound in the store.
func (p *Poller) setInboundStatus(inboundID string, status string) error {
	return p.store.UpdateAndSave(func(st *state.State) {
		ib, ok := st.Inbounds[inboundID]
		if !ok {
			ib = state.InboundState{InboundID: inboundID}
		}
		ib.UserLoadStatus = status
		st.Inbounds[inboundID] = ib
	})
}

// updateInboundState updates the full inbound state after a successful apply.
func (p *Poller) updateInboundState(inboundID, etag, revision string, userCount int, status string) error {
	return p.store.UpdateAndSave(func(st *state.State) {
		ib, ok := st.Inbounds[inboundID]
		if !ok {
			ib = state.InboundState{InboundID: inboundID}
		}
		ib.UserETag = etag
		ib.UserRevision = revision
		ib.UserCount = userCount
		ib.UserLoadStatus = status
		st.Inbounds[inboundID] = ib
	})
}
