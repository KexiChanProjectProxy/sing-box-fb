package runtime

import (
	"sync"

	"github.com/sagernet/sing-box/adapter"
)

var _ adapter.ManagedUserDirectory = (*userDirectory)(nil)

// userDirectory maps (inbound tag, routing identity) to panel user metadata
// for the access log. It is owned by the Manager, so it outlives each Box
// instance; connections that close while a Box is being replaced still
// resolve.
type userDirectory struct {
	access   sync.RWMutex
	inbounds map[string]map[string]adapter.ManagedUserInfo
}

func newUserDirectory() *userDirectory {
	return &userDirectory{inbounds: make(map[string]map[string]adapter.ManagedUserInfo)}
}

// LookupManagedUser implements adapter.ManagedUserDirectory.
func (d *userDirectory) LookupManagedUser(inbound string, user string) (adapter.ManagedUserInfo, bool) {
	if user == "" {
		return adapter.ManagedUserInfo{}, false
	}
	d.access.RLock()
	defer d.access.RUnlock()
	info, loaded := d.inbounds[inbound][user]
	return info, loaded
}

// replace swaps the whole user set of one inbound.
// Users are indexed by both routing identity and user_id, since inbounds
// differ in which of the two they put on the connection metadata.
func (d *userDirectory) replace(inbound string, users []adapter.ManagedUser) {
	entries := make(map[string]adapter.ManagedUserInfo, len(users))
	for _, u := range users {
		info := adapter.ManagedUserInfo{DisplayName: u.DisplayName, Tag: u.Tag}
		if u.UserID != "" {
			entries[u.UserID] = info
		}
		if u.Name != "" {
			entries[u.Name] = info
		}
	}
	d.access.Lock()
	d.inbounds[inbound] = entries
	d.access.Unlock()
}

// retain drops inbounds whose tag is not in tags.
func (d *userDirectory) retain(tags map[string]struct{}) {
	d.access.Lock()
	defer d.access.Unlock()
	for tag := range d.inbounds {
		if _, keep := tags[tag]; !keep {
			delete(d.inbounds, tag)
		}
	}
}
