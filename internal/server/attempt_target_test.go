package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ahkimkoo/hermes-taskboard/internal/attempt"
	"github.com/ahkimkoo/hermes-taskboard/internal/auth"
	"github.com/ahkimkoo/hermes-taskboard/internal/hermes"
	"github.com/ahkimkoo/hermes-taskboard/internal/store"
	"github.com/ahkimkoo/hermes-taskboard/internal/userdir"
)

// Both models are served by ONE endpoint. Checking the server ID alone would
// miss a handler that silently discards the selected model.
func TestAttemptTargetSameServerModel(t *testing.T) {
	h := newTestServer(t)
	s := h.srv
	ctx := context.Background()
	calls := make(chan map[string]any, 4)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			fmt.Fprint(w, `{"data":[{"id":"gpt-5.6-sol"},{"id":"gpt-6.3-astra"},{"id":"fast","root":"actual-model","parent":"gateway"}]}`)
		case "/v1/responses":
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			calls <- body
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"new-response\"},\"output_text\":\"ok\"}\n\n")
		default:
			http.NotFound(w, r)
		}
	}))
	defer gateway.Close()
	const old = "gpt-5.6-sol"
	const next = "gpt-6.3-astra"
	if err := h.users.Mutate("admin", func(u *userdir.UserConfig) error {
		u.HermesServers = []userdir.HermesServer{{ID: "default", BaseURL: gateway.URL, Model: old, MaxConcurrent: 2}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	s.Pool.Reload([]hermes.PoolEntry{{ID: "default", BaseURL: gateway.URL}})
	s.Runner = attempt.New(h.cfg, s.Stores, s.FS, h.users, s.Pool, s.Hub, s.Board)
	st, err := s.Stores.Get("admin")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTask(ctx, &store.Task{ID: "task", Title: "test", Status: store.StatusVerify}); err != nil {
		t.Fatal(err)
	}
	fs := s.FS.Get("admin")
	for _, id := range []string{"selected", "other"} {
		a := &store.Attempt{ID: id, TaskID: "task", Model: old, ServerID: "default", State: store.AttemptCompleted}
		if err := st.CreateAttempt(ctx, a); err != nil {
			t.Fatal(err)
		}
		if err := fs.SaveAttemptMeta(&store.AttemptMeta{ID: id, TaskID: a.TaskID, ServerID: a.ServerID, Model: old,
			Session: store.AttemptSession{ConversationID: id, LatestResponseID: "prior-response"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := fs.AppendEvent(id, map[string]any{"event": "user_message", "kind": "system", "input": "preserve context"}); err != nil {
			t.Fatal(err)
		}
	}
	request := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req.WithContext(auth.WithUser(req.Context(), h.admin)))
		return w
	}
	const path = "/api/attempts/selected/target"
	const change = `{"server_id":"default","model":"gpt-6.3-astra"}`
	const catalog = "/api/servers/default/models"
	models := request("GET", catalog, "")
	if models.Code != 200 || !strings.Contains(models.Body.String(), `"root":"actual-model"`) {
		t.Errorf("missing resolved model in catalog: %s", models.Body)
	}
	private := httptest.NewRecorder()
	r := httptest.NewRequest("GET", catalog, nil)
	s.Handler().ServeHTTP(private, r.WithContext(auth.WithUser(r.Context(), h.regular)))
	if private.Code != 404 {
		t.Errorf("private backend catalog exposed: status=%d", private.Code)
	}
	if err := st.UpdateAttemptState(ctx, "selected", store.AttemptQueued); err != nil {
		t.Fatal(err)
	}
	if w := request("PATCH", path, change); w.Code == 200 {
		t.Fatal("queued conversation was switched")
	}
	if err := st.UpdateAttemptState(ctx, "selected", store.AttemptCompleted); err != nil {
		t.Fatal(err)
	}
	w := request("PATCH", path, change)
	if w.Code != 200 {
		t.Fatalf("switch: %d %s", w.Code, w.Body.String())
	}
	check := func() {
		t.Helper()
		a, err := st.GetAttempt(ctx, "selected")
		if err != nil || a.Model != next || a.ServerID != "default" {
			t.Fatalf("PATCH returned success but saved %+v, want default/%s: %v", a, next, err)
		}
		m, err := fs.LoadAttemptMeta(a.ID)
		if err != nil || m == nil || m.Model != next || m.Session.LatestResponseID != "prior-response" {
			t.Fatalf("same server must preserve the previous response chain: %+v, %v", m, err)
		}
		other, err := st.GetAttempt(ctx, "other")
		if err != nil || other.Model != old || len(calls) != 0 {
			t.Fatal("switch started work or changed another conversation")
		}
	}
	check()
	if w = request("PATCH", path, `{"server_id":"default","model":"unlisted"}`); w.Code != 400 {
		t.Fatalf("invalid model accepted: %d", w.Code)
	}
	if w = request("PATCH", path, change); w.Code != 200 {
		t.Fatal("idempotent switch failed")
	}
	check()
	if w = request("POST", "/api/attempts/selected/messages", `{"text":"next question"}`); w.Code != 202 {
		t.Fatal(w.Code, w.Body.String())
	}
	select {
	case b := <-calls:
		if b["model"] != next || b["previous_response_id"] != "prior-response" || b["input"] != "next question" || b["conversation_history"] != nil {
			t.Errorf("unexpected next turn: %v", b)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no follow-up request")
	}
	for until := time.Now().Add(3 * time.Second); time.Now().Before(until); {
		a, err := st.GetAttempt(ctx, "selected")
		if err == nil && a.State == store.AttemptCompleted {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("follow-up did not complete")
}
