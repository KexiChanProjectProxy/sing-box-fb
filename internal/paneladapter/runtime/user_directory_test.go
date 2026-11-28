package runtime

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/internal/paneladapter/contract"
	"github.com/sagernet/sing-box/internal/paneladapter/state"
	"github.com/sagernet/sing-box/internal/paneladapter/traffic"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/service"

	"github.com/sagernet/sing-box"
)

func TestUserDirectory_ReplaceAndLookup(t *testing.T) {
	d := newUserDirectory()
	d.replace("vless-in", []adapter.ManagedUser{
		{UserID: "u1", Name: "u1", DisplayName: "Alice", Tag: "vip"},
		{UserID: "u2", Name: "rid-2", DisplayName: "李雷"},
	})
	if info, ok := d.LookupManagedUser("vless-in", "u1"); !ok || info.DisplayName != "Alice" || info.Tag != "vip" {
		t.Fatalf("u1 = %+v, %v", info, ok)
	}
	// Indexed by both routing identity and user_id.
	for _, key := range []string{"u2", "rid-2"} {
		if info, ok := d.LookupManagedUser("vless-in", key); !ok || info.DisplayName != "李雷" || info.Tag != "" {
			t.Fatalf("%s = %+v, %v", key, info, ok)
		}
	}
	if _, ok := d.LookupManagedUser("other-in", "u1"); ok {
		t.Fatal("lookup must be scoped per inbound")
	}
	if _, ok := d.LookupManagedUser("vless-in", ""); ok {
		t.Fatal("empty user must not resolve")
	}

	// A new snapshot replaces the whole set.
	d.replace("vless-in", []adapter.ManagedUser{{UserID: "u1", Name: "u1", DisplayName: "Alice B", Tag: ""}})
	if info, _ := d.LookupManagedUser("vless-in", "u1"); info.DisplayName != "Alice B" || info.Tag != "" {
		t.Fatalf("u1 after replace = %+v", info)
	}
	if _, ok := d.LookupManagedUser("vless-in", "u2"); ok {
		t.Fatal("omitted user must be removed")
	}

	d.replace("hy2-in", []adapter.ManagedUser{{UserID: "u3", Name: "u3"}})
	d.retain(map[string]struct{}{"hy2-in": {}})
	if _, ok := d.LookupManagedUser("vless-in", "u1"); ok {
		t.Fatal("retain must drop unmanaged inbounds")
	}
	if _, ok := d.LookupManagedUser("hy2-in", "u3"); !ok {
		t.Fatal("retain must keep managed inbounds")
	}
}

type contextRecordingFactory struct {
	ctx context.Context
}

func (f *contextRecordingFactory) Create(ctx context.Context, _ option.Options) (*box.Box, error) {
	f.ctx = ctx
	return nil, errors.New("contextRecordingFactory: no real box")
}

func TestApplyConfig_InjectsUserDirectoryAndPrunes(t *testing.T) {
	store, err := state.NewStore(filepath.Join(t.TempDir(), "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	recorder := &contextRecordingFactory{}
	m, err := NewManager(&fakeClient{}, store, traffic.NewTracker(map[string]string{}), log.NewNOPFactory(), WithBoxFactory(recorder))
	if err != nil {
		t.Fatal(err)
	}
	m.users.replace("hy2-in", []adapter.ManagedUser{{UserID: "u1", Name: "u1", DisplayName: "Alice"}})
	m.users.replace("gone-in", []adapter.ManagedUser{{UserID: "u2", Name: "u2"}})

	cfg := validTestConfig("rev-1", contract.ApplyOnConfigRecreateInstance, nil)
	m.mu.Lock()
	_ = m.applyConfigLocked(context.Background(), cfg, "etag-1")
	m.mu.Unlock()

	if recorder.ctx == nil {
		t.Fatal("factory not called")
	}
	directory := service.FromContext[adapter.ManagedUserDirectory](recorder.ctx)
	if directory != adapter.ManagedUserDirectory(m.users) {
		t.Fatal("box context must carry the manager's user directory")
	}
	if _, ok := m.users.LookupManagedUser("hy2-in", "u1"); !ok {
		t.Fatal("still-managed inbound must keep its users across recreate")
	}
	if _, ok := m.users.LookupManagedUser("gone-in", "u2"); ok {
		t.Fatal("inbound dropped from config must be pruned")
	}
}
