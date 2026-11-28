package adapter

import (
	"errors"
	"fmt"
)

// ErrInboundNotFound is returned when the requested inbound tag does not exist.
var ErrInboundNotFound = errors.New("inbound not found")

// ErrInboundNotManaged is returned when the inbound does not support managed users.
var ErrInboundNotManaged = errors.New("inbound does not support managed users")

// ManagedUserCredential represents a user's authentication credential
// in the adapter-internal format. It is protocol-agnostic.
type ManagedUserCredential struct {
	UserID   string
	Name     string
	Password string
}

// ManagedUser represents one managed user for an inbound.
type ManagedUser struct {
	UserID string
	// Name is the routing identity matched by auth_user (the panel user_id),
	// not the mutable display name.
	Name       string
	Credential ManagedUserCredential
	// DisplayName and Tag are panel metadata for access logs only.
	// They never affect authentication or routing.
	DisplayName string
	Tag         string
}

// ManagedUserInfo is the panel metadata of one managed user.
type ManagedUserInfo struct {
	DisplayName string
	Tag         string
}

// ManagedUserDirectory resolves the user identity seen on a connection
// (InboundContext.User or UserID) to panel metadata, per inbound tag.
// Implementations must be safe for concurrent use.
type ManagedUserDirectory interface {
	LookupManagedUser(inbound string, user string) (ManagedUserInfo, bool)
}

// ManagedUserInbound is an inbound that supports managed user replacement.
type ManagedUserInbound interface {
	Inbound
	// ReplaceUsers replaces the entire managed user set.
	// Absent users are removed; an empty slice means no users allowed.
	ReplaceUsers(users []ManagedUser) error
}

// ErrInboundNotFoundTag wraps ErrInboundNotFound with the tag that was not found.
func ErrInboundNotFoundTag(tag string) error {
	return fmt.Errorf("%w: %s", ErrInboundNotFound, tag)
}

// ErrInboundNotManagedTag wraps ErrInboundNotManaged with the tag that is not managed.
func ErrInboundNotManagedTag(tag string) error {
	return fmt.Errorf("%w: %s", ErrInboundNotManaged, tag)
}
