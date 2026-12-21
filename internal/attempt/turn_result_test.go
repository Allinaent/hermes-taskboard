package attempt

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ahkimkoo/hermes-taskboard/internal/hermes"
	"github.com/ahkimkoo/hermes-taskboard/internal/store"
)

func (h *testHarness) waitForIdle(id string) *store.Attempt {
	h.t.Helper()
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
		h.runner.mu.Lock()
		_, active := h.runner.active[id]
		h.runner.mu.Unlock()
		if !active {
			att, err := h.store.GetAttempt(context.Background(), id)
			if err != nil {
				h.t.Fatal(err)
			}
			return att
		}
		time.Sleep(10 * time.Millisecond)
	}
	h.t.Fatal("attempt did not settle")
	return nil
}

func TestTurnSettlement(t *testing.T) {
	const answer = `{"id":"resp_current","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"verified"}]}]}`
	const progress = `{"type":"response.output_text.delta","delta":"checking"}`
	const tool = `{"type":"response.output_item.done","item":{"type":"function_call_output","call_id":"cmd","output":"ok"}}`
	const call = `{"type":"response.output_item.added","item":{"type":"function_call","call_id":"pending","name":"exec_command"}}`
	const closed = `{"type":"response.output_item.done","item":{"type":"function_call_output","call_id":"pending","output":"ok"}}`
	const mirror = `{"type":"response.completed","response":{"id":"resp_current","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"checking"}]}]}}`
	const textDone = `{"type":"response.output_text.done","text":"checking"}`
	const sep = "\n\ndata: "
	const done = `{"type":"response.completed","response":` + answer + `}`
	for _, scenario := range []struct {
		name     string
		terminal string
		stored   string
		want     store.AttemptState
	}{
		{"final answer", done, "", store.AttemptCompleted},
		{"unresolved parallel command", call + sep + tool + sep + textDone + sep + done, "", store.AttemptNeedsAttention},
		{"echo of pre-tool progress", call + sep + closed + sep + textDone + sep + mirror, "", store.AttemptNeedsAttention},
		{"new text after tools", call + sep + closed + sep + `{"type":"response.output_text.delta","delta":"verified"}` + sep + done, "", store.AttemptCompleted},
		{"completed from store with pending tool", call, answer, store.AttemptNeedsAttention},
		{"stored echo of pre-tool progress", call + sep + closed, `{"id":"resp_current","status":"completed","output_text":"checking"}`, store.AttemptNeedsAttention},
		{"stored result closes streamed call", call, `{"id":"resp_current","status":"completed","output":[{"type":"function_call_output","call_id":"pending","output":"ok"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"verified"}]}]}`, store.AttemptCompleted},
		{"only tools", `{"type":"response.completed","response":{"id":"resp_current","status":"completed","output":[]}}`, "", store.AttemptNeedsAttention},
		{"commentary", `{"type":"response.completed","response":{"id":"resp_current","output":[{"type":"message","phase":"commentary","content":[{"type":"output_text","text":"checking"}]}]}}`, "", store.AttemptNeedsAttention},
		{"flat commentary mirror", `{"type":"response.completed","response":{"id":"resp_current","output_text":"checking","output":[{"type":"message","phase":"commentary","content":[{"type":"output_text","text":"checking"}]}]}}`, "", store.AttemptNeedsAttention},
		{"partial flag", `{"type":"response.completed","response":{"id":"resp_current","status":"completed","partial":true,"output_text":"checking"}}`, "", store.AttemptNeedsAttention},
		{"approved then completed", "{\"type\":\"approval_required\"}\n\ndata: " + done, "", store.AttemptCompleted},
		{"partial", `{"type":"response.incomplete","response":{"id":"resp_current","status":"incomplete"}}`, "", store.AttemptNeedsAttention},
		{"cancelled remotely", `{"type":"response.cancelled","response":{"id":"resp_current","status":"cancelled"}}`, "", store.AttemptNeedsAttention},
		{"contradictory status", `{"type":"response.completed","response":{"status":"incomplete"},"output_text":"checking"}`, "", store.AttemptNeedsAttention},
		{"failed", `{"type":"response.failed","response":{"error":{"message":"turn timed out"}}}`, "", store.AttemptFailed},
		{"dropped, stored", "", answer, store.AttemptCompleted},
		{"dropped, unknown", "", "", store.AttemptNeedsAttention},
		{"dropped, wrong response", "", `{"id":"resp_other","status":"completed","output_text":"other"}`, store.AttemptNeedsAttention},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			harness := newHarness(t)
			id := harness.newAttempt()
			meta, _ := harness.fs.LoadAttemptMeta(id)
			meta.Session.LatestResponseID = "resp_prior"
			if err := harness.fs.SaveAttemptMeta(meta); err != nil {
				t.Fatal(err)
			}
			var posts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if request.Method == "GET" && request.URL.Path == "/v1/responses/resp_current" && scenario.stored != "" {
					fmt.Fprint(writer, scenario.stored)
					return
				}
				if request.Method != "POST" || request.URL.Path != "/v1/responses" {
					http.NotFound(writer, request)
					return
				}
				posts.Add(1)
				writer.Header().Set("Content-Type", "text/event-stream")
				for _, event := range []string{`{"type":"response.created","response":{"id":"resp_current"}}`, progress, tool, scenario.terminal} {
					if event != "" {
						fmt.Fprintf(writer, "data: %s\n\n", event)
					}
				}
			}))
			defer server.Close()
			harness.runner.Pool.Reload([]hermes.PoolEntry{{ID: "test-srv", BaseURL: server.URL}})
			ctx := context.Background()
			if err := harness.runner.SendMessage(ctx, harness.username, id, "continue"); err != nil {
				t.Fatal(err)
			}
			att := harness.waitForIdle(id)
			task, _ := harness.store.GetTask(ctx, att.TaskID)
			meta, _ = harness.fs.LoadAttemptMeta(id)
			if att.State != scenario.want || meta.Session.CurrentRunID != "" {
				t.Fatalf("state=%s, session=%+v", att.State, meta.Session)
			}
			if scenario.want == store.AttemptCompleted {
				if task.Status != store.StatusVerify || meta.Session.LatestResponseID != "resp_current" || meta.Summary != "verified" {
					t.Fatalf("completed: status=%s, meta=%+v", task.Status, meta)
				}
			} else {
				if task.Status != store.StatusExecute || meta.Session.LatestResponseID != "resp_prior" || meta.LastFailure == nil || !meta.LastFailure.ToolActive {
					t.Fatalf("unfinished: status=%s, meta=%+v", task.Status, meta)
				}
				// A stale Stop click cannot convert an unconfirmed result into success.
				if err := harness.runner.Cancel(ctx, harness.username, id); err != nil {
					t.Fatal(err)
				}
				if after := harness.waitForIdle(id); after.State != scenario.want {
					t.Fatalf("late stop changed %s to %s", scenario.want, after.State)
				}
				(&Resumer{Runner: harness.runner}).tick(ctx)
				harness.waitForIdle(id)
			}
			if posts.Load() != 1 {
				t.Fatalf("dispatched %d times", posts.Load())
			}
		})
	}
}

func TestRestartRequiresVerifiedTerminal(t *testing.T) {
	for _, scenario := range []struct {
		name  string
		id    string
		body  string
		state store.AttemptState
	}{
		{"EOF", "run_test", "data: [DONE]\n\n", store.AttemptNeedsAttention},
		{"failed", "run_test", "data: {\"event\":\"run.failed\",\"error\":\"interrupted\"}\n\n", store.AttemptFailed},
		{"complete", "run_test", "data: {\"event\":\"run.completed\",\"completed\":true,\"output\":\"verified\"}\n\n", store.AttemptCompleted},
		{"foreign", "run_test", "data: {\"event\":\"run.completed\",\"run_id\":\"run_other\",\"completed\":true,\"output\":\"verified\"}\n\n", store.AttemptNeedsAttention},
		{"conflicting flags", "run_test", "data: {\"event\":\"run.completed\",\"failed\":true,\"completed\":true,\"output\":\"bad\"}\n\n", store.AttemptFailed},
		{"response", "resp_test", `{"id":"resp_test","status":"completed","output_text":"verified"}`, store.AttemptCompleted},
		{"stored missing command output", "resp_test", `{"id":"resp_test","status":"completed","output":[{"type":"function_call","call_id":"a","name":"exec_command"},{"type":"function_call","call_id":"b"},{"type":"function_call_output","call_id":"b","output":"ok"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"checking"}]}]}`, store.AttemptNeedsAttention},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			harness := newHarness(t)
			id := harness.newAttempt()
			meta, _ := harness.fs.LoadAttemptMeta(id)
			meta.Session.CurrentRunID = scenario.id
			if err := harness.fs.SaveAttemptMeta(meta); err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				if request.Method != "GET" || (request.URL.Path != "/v1/runs/run_test/events" && request.URL.Path != "/v1/responses/resp_test") {
					t.Errorf("unexpected recovery: %s %s", request.Method, request.URL.Path)
				}
				fmt.Fprint(writer, scenario.body)
			}))
			defer server.Close()
			harness.runner.Pool.Reload([]hermes.PoolEntry{{ID: "test-srv", BaseURL: server.URL}})
			if _, _, err := harness.runner.ResumeOrphans(context.Background(), []string{harness.username}); err != nil {
				t.Fatal(err)
			}
			att := harness.waitForIdle(id)
			meta, _ = harness.fs.LoadAttemptMeta(id)
			if att.State != scenario.state || meta.Session.CurrentRunID != "" {
				t.Fatalf("state=%s, session=%+v", att.State, meta.Session)
			}
		})
	}
}

func TestUnresolvedSiblingBlocksVerify(t *testing.T) {
	for _, state := range []store.AttemptState{store.AttemptFailed, store.AttemptNeedsAttention} {
		t.Run(string(state), func(t *testing.T) {
			ctx := context.Background()
			h := newHarness(t)
			id := h.newAttempt()
			att, err := h.store.GetAttempt(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			sibling := *att
			sibling.ID, sibling.State = "sibling", state
			if err := h.store.CreateAttempt(ctx, &sibling); err != nil {
				t.Fatal(err)
			}
			if err := h.runner.SendMessage(ctx, h.username, id, "work"); err != nil {
				t.Fatal(err)
			}
			h.waitForIdle(id)
			task, err := h.store.GetTask(ctx, att.TaskID)
			if err != nil || task.Status != store.StatusExecute || task.UnresolvedAttempts != 1 {
				t.Fatalf("premature Verify: %+v err=%v", task, err)
			}
			listed, err := h.store.ListTasks(ctx, store.TaskFilter{})
			if err != nil || len(listed) != 1 || listed[0].UnresolvedAttempts != 1 {
				t.Fatalf("missing unresolved attempt in list: %+v err=%v", listed, err)
			}
			if err := h.store.UpdateAttemptState(ctx, sibling.ID, store.AttemptCompleted); err != nil {
				t.Fatal(err)
			}
			if err := h.runner.Board.MaybeAdvanceAfterAttempt(ctx, h.store, att.TaskID); err != nil {
				t.Fatal(err)
			}
			task, err = h.store.GetTask(ctx, att.TaskID)
			if err != nil || task.Status != store.StatusVerify || task.UnresolvedAttempts != 0 {
				t.Fatalf("verified sibling not counted: %+v err=%v", task, err)
			}
		})
	}
}

func TestVerifiedTerminalDoesNotNeedSocketEOF(t *testing.T) {
	h := newHarness(t)
	id := h.newAttempt()
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_done\",\"status\":\"completed\",\"output_text\":\"verified\"}}\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-req.Context().Done():
			close(closed)
		case <-time.After(3 * time.Second):
		}
	}))
	defer server.Close()
	h.runner.Pool.Reload([]hermes.PoolEntry{{ID: "test-srv", BaseURL: server.URL}})
	if err := h.runner.SendMessage(context.Background(), h.username, id, "work"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Error("reader still waiting for EOF after the terminal event")
	}
	if att := h.waitForIdle(id); att.State != store.AttemptCompleted {
		t.Fatalf("state=%s", att.State)
	}
}

func TestRecoveryCannotReplayLiveUserTurn(t *testing.T) {
	h := newHarness(t)
	id := h.newAttempt()
	ctx := context.Background()
	h.fake.setMode("cancel")
	if err := h.runner.SendMessage(ctx, h.username, id, "work"); err != nil {
		t.Fatal(err)
	}
	waitForSeen(t, h, 1, 3*time.Second)
	defer func() {
		_ = h.runner.Cancel(ctx, h.username, id)
		h.waitForIdle(id)
	}()
	resumed, failed, err := h.runner.ResumeOrphans(ctx, []string{h.username})
	if resumed != 0 || failed != 0 || err != nil {
		t.Errorf("already-owned attempt considered orphan: %d/%d %v", resumed, failed, err)
	}
	h.runner.mu.Lock()
	queued := len(h.runner.active[id].queue)
	h.runner.mu.Unlock()
	if queued != 0 {
		t.Fatalf("injected %d synthetic messages into a live turn", queued)
	}
}
