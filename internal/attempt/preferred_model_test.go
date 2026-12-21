package attempt

import (
	"context"
	"testing"

	"github.com/ahkimkoo/hermes-taskboard/internal/hermes"
	"github.com/ahkimkoo/hermes-taskboard/internal/store"
	"github.com/ahkimkoo/hermes-taskboard/internal/userdir"
)

func TestResolveDispatchTargetHonorsPreferredModel(t *testing.T) {
	h := newHarness(t)
	if err := h.runner.Users.Mutate(h.username, func(u *userdir.UserConfig) error {
		u.HermesServers = []userdir.HermesServer{{
			ID: "default", BaseURL: h.httpSrv.URL, Model: "gpt-5.6-sol", MaxConcurrent: 10,
		}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	h.runner.Pool.Reload([]hermes.PoolEntry{{ID: "default", BaseURL: h.httpSrv.URL}})
	h.fake.mu.Lock()
	h.fake.handleModels = true
	h.fake.mu.Unlock()
	task := &store.Task{
		ID: "preferred-model", Title: "preferred model", Status: store.StatusPlan,
		PreferredServer: "default", PreferredModel: "gpt-6.3-astra",
	}

	sv, model, err := h.runner.resolveDispatchTarget(context.Background(), h.username, task, "")
	if err != nil {
		t.Fatal(err)
	}
	if sv.ID != "default" || model != "gpt-6.3-astra" {
		t.Fatalf("preferred target = %s/%s, want default/gpt-6.3-astra", sv.ID, model)
	}
}
