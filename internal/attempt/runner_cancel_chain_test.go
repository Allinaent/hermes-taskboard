package attempt

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ahkimkoo/hermes-taskboard/internal/board"
	"github.com/ahkimkoo/hermes-taskboard/internal/config"
	"github.com/ahkimkoo/hermes-taskboard/internal/hermes"
	"github.com/ahkimkoo/hermes-taskboard/internal/sse"
	"github.com/ahkimkoo/hermes-taskboard/internal/store"
	"github.com/ahkimkoo/hermes-taskboard/internal/store/fsstore"
	"github.com/ahkimkoo/hermes-taskboard/internal/userdir"
)

// fakeHermes simulates the subset of the Hermes /v1/responses endpoint that
// matters for the previous_response_id chaining bug:
//   - tracks which response ids have "completed" on the server (i.e. would be
//     retained and accepted as a future previous_response_id)
//   - returns 404 "Previous response not found" for ids that were never
//     completed (e.g. cancelled mid-stream), mirroring real Hermes behavior
type fakeHermes struct {
	mu           sync.Mutex
	completed    map[string]bool    // ids Hermes would keep as chain anchors
	seenPrevIDs  []string           // previous_response_id received on each call
	seenInputs   []any              // input payload received on each call
	seenHistory  [][]map[string]any // explicit conversation_history received on each call
	seenMetadata []map[string]any   // request metadata received on each call
	seenPrompts  []string           // instructions received on each call
	nextID       atomic.Int32
	// mode controls the next stream's outcome: "complete", "failed", or "cancel".
	// In "cancel" mode the handler sends response.created then hangs until
	// the HTTP client (runner) disconnects — simulating the user hitting Stop.
	mode string
	// createdSent fires after each response.created has been flushed, so
	// tests can deterministically wait for the client to have processed
	// that event before cancelling.
	createdSent  chan string
	handleModels bool
}

func newFakeHermes() *fakeHermes {
	return &fakeHermes{
		completed:   map[string]bool{},
		mode:        "complete",
		createdSent: make(chan string, 8),
	}
}

func (f *fakeHermes) setMode(m string) {
	f.mu.Lock()
	f.mode = m
	f.mu.Unlock()
}

func (f *fakeHermes) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.seenPrevIDs...)
}

func (f *fakeHermes) inputs() []any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]any(nil), f.seenInputs...)
}

func (f *fakeHermes) histories() [][]map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]map[string]any, len(f.seenHistory))
	copy(out, f.seenHistory)
	return out
}

func (f *fakeHermes) metadata() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]map[string]any(nil), f.seenMetadata...)
}

func (f *fakeHermes) prompts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.seenPrompts...)
}

func (f *fakeHermes) markCompleted(id string) {
	f.mu.Lock()
	f.completed[id] = true
	f.mu.Unlock()
}

func (f *fakeHermes) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/models" {
		w.Header().Set("Content-Type", "application/json")
		if !f.handleModels {
			fmt.Fprint(w, `{"data":[{"id":"gpt-5.6-sol"}]}`)
			return
		}
		fmt.Fprint(w, `{"data":[{"id":"gpt-5.6-sol"},{"id":"gpt-6.3-astra"}]}`)
		return
	}
	if r.URL.Path == "/health/detailed" {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	}
	if r.URL.Path != "/v1/responses" {
		http.NotFound(w, r)
		return
	}
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	prev, _ := body["previous_response_id"].(string)

	f.mu.Lock()
	f.seenPrevIDs = append(f.seenPrevIDs, prev)
	f.seenInputs = append(f.seenInputs, body["input"])
	var history []map[string]any
	if raw, ok := body["conversation_history"].([]any); ok {
		for _, item := range raw {
			if message, ok := item.(map[string]any); ok {
				history = append(history, message)
			}
		}
	}
	f.seenHistory = append(f.seenHistory, history)
	metadata, _ := body["metadata"].(map[string]any)
	f.seenMetadata = append(f.seenMetadata, metadata)
	prompt, _ := body["instructions"].(string)
	f.seenPrompts = append(f.seenPrompts, prompt)
	mode := f.mode
	validPrev := prev == "" || f.completed[prev]
	f.mu.Unlock()

	if !validPrev {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprintf(w, `{"error":{"message":"Previous response not found: %s","type":"invalid_request_error","param":null,"code":null}}`, prev)
		return
	}

	id := fmt.Sprintf("resp_%d", f.nextID.Add(1))
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	writeEvent := func(obj any) {
		b, _ := json.Marshal(obj)
		fmt.Fprintf(w, "data: %s\n\n", b)
		if flusher != nil {
			flusher.Flush()
		}
	}

	writeEvent(map[string]any{
		"type":     "response.created",
		"response": map[string]any{"id": id},
	})
	// Non-blocking signal so multiple concurrent callers don't stall if the
	// test isn't draining.
	select {
	case f.createdSent <- id:
	default:
	}

	if mode == "cancel" {
		// Hang until the runner cancels its HTTP request context. This
		// mirrors a Hermes run that was in-flight when the user clicked
		// Stop — the server never finishes the response, so the id won't
		// enter `completed` and is invalid as a future chain anchor.
		<-r.Context().Done()
		return
	}
	if mode == "failed" {
		writeEvent(map[string]any{
			"type": "response.failed",
			"response": map[string]any{
				"id":    id,
				"error": map[string]any{"message": "input exceeds maximum length"},
			},
		})
		return
	}
	if mode == "empty" {
		writeEvent(map[string]any{
			"type":        "response.completed",
			"response":    map[string]any{"id": id},
			"output_text": "",
		})
		return
	}

	// Complete the response.
	writeEvent(map[string]any{
		"type":        "response.completed",
		"response":    map[string]any{"id": id},
		"output_text": "ok",
	})
	f.markCompleted(id)
}

// testHarness bundles the pieces a test drives runOnce through.
type testHarness struct {
	t        *testing.T
	runner   *Runner
	store    *store.Store
	fs       *fsstore.FS
	fake     *fakeHermes
	httpSrv  *httptest.Server
	username string
}

const testUsername = "testuser"

func newHarness(t *testing.T) *testHarness {
	t.Helper()
	dir := t.TempDir()

	cfg, err := config.NewStore(filepath.Join(dir, "config.yaml"), filepath.Join(dir, "secret.key"))
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	// Seed userdir with a single test user so the Runner's tag lookup
	// and other userdir-backed paths have something to find.
	users := userdir.New(dir, cfg.Secret())
	if err := users.Create(&userdir.UserConfig{
		Username: testUsername, PasswordHash: "x", IsAdmin: true,
		HermesServers: []userdir.HermesServer{{
			ID: "test-srv", BaseURL: "http://placeholder", WorkDir: "/srv/projects/haochu99",
		}},
	}); err != nil {
		t.Fatalf("seed user: %v", err)
	}

	stores := store.NewManager(dir)
	t.Cleanup(func() { stores.Close() })
	st, err := stores.Get(testUsername)
	if err != nil {
		t.Fatalf("open user store: %v", err)
	}
	fsMgr := fsstore.NewManager(dir)
	fs := fsMgr.Get(testUsername)

	fake := newFakeHermes()
	srv := httptest.NewServer(http.HandlerFunc(fake.handle))
	t.Cleanup(srv.Close)

	pool := hermes.NewPool()
	pool.Reload([]hermes.PoolEntry{{ID: "test-srv", BaseURL: srv.URL, APIKey: "k", IsDefault: true}})

	hub := sse.NewHub()
	boardSvc := board.New(hub)

	runner := New(cfg, stores, fsMgr, users, pool, hub, boardSvc)
	return &testHarness{t: t, runner: runner, store: st, fs: fs, fake: fake, httpSrv: srv, username: testUsername}
}

// newAttempt inserts a bare attempt row + empty meta ready for runOnce.
func (h *testHarness) newAttempt() string {
	h.t.Helper()
	ctx := context.Background()
	// A task row isn't strictly required — buildSystemPrompt gracefully
	// falls back to the default persona when GetTask errors. Still, add
	// one for realism.
	task := &store.Task{ID: "task-" + randSuffix(), Title: "test", Status: store.StatusExecute}
	if err := h.store.CreateTask(ctx, task); err != nil {
		h.t.Fatalf("create task: %v", err)
	}
	att := &store.Attempt{
		ID:       "att-" + randSuffix(),
		TaskID:   task.ID,
		ServerID: "test-srv",
		Model:    "gpt-4o",
		State:    store.AttemptQueued,
	}
	if err := h.store.CreateAttempt(ctx, att); err != nil {
		h.t.Fatalf("create attempt: %v", err)
	}
	if err := h.fs.SaveAttemptMeta(&store.AttemptMeta{
		ID:       att.ID,
		TaskID:   att.TaskID,
		ServerID: att.ServerID,
		Model:    att.Model,
		Session:  store.AttemptSession{ConversationID: att.ID},
	}); err != nil {
		h.t.Fatalf("save meta: %v", err)
	}
	return att.ID
}

func TestPenpotTaskPromptRequiresDirectMCP(t *testing.T) {
	h := newHarness(t)
	attemptID := h.newAttempt()
	att, err := h.store.GetAttempt(context.Background(), attemptID)
	if err != nil {
		t.Fatalf("get attempt: %v", err)
	}
	task, err := h.store.GetTask(context.Background(), att.TaskID)
	if err != nil {
		t.Fatalf("get task: %v", err)
	}
	task.Title = "penpot首页cell样式调整"
	if err := h.store.UpdateTask(context.Background(), task); err != nil {
		t.Fatalf("update task: %v", err)
	}

	if err := h.runner.runOnce(context.Background(), h.username, attemptID, "继续", false); err != nil {
		t.Fatalf("runOnce: %v", err)
	}
	prompts := h.fake.prompts()
	if len(prompts) != 1 {
		t.Fatalf("expected one system prompt, got %d", len(prompts))
	}
	for _, want := range []string{"penpot MCP", "cua_repl", "Chrome"} {
		if !strings.Contains(prompts[0], want) {
			t.Fatalf("Penpot routing prompt missing %q: %s", want, prompts[0])
		}
	}
}

func TestPenpotDescriptionAlsoRequiresDirectMCP(t *testing.T) {
	h := newHarness(t)
	attemptID := h.newAttempt()
	att, err := h.store.GetAttempt(context.Background(), attemptID)
	if err != nil {
		t.Fatalf("get attempt: %v", err)
	}
	if err := h.fs.SaveTaskDoc(&fsstore.TaskDoc{
		ID:          att.TaskID,
		Description: "请在 Penpot 实时画板调整首页 Cell",
	}); err != nil {
		t.Fatalf("save task doc: %v", err)
	}

	if err := h.runner.runOnce(context.Background(), h.username, attemptID, "继续", false); err != nil {
		t.Fatalf("runOnce: %v", err)
	}
	prompts := h.fake.prompts()
	if len(prompts) != 1 || !strings.Contains(prompts[0], "mcp.penpot") {
		t.Fatalf("description-based Penpot routing missing: %v", prompts)
	}
}

func randSuffix() string {
	return fmt.Sprintf("%d", time.Now().UnixNano())
}

// runCancelledTurn drives one runOnce that will be interrupted mid-stream
// (after response.created has been *processed by the runner*, before
// response.completed) via ctx cancellation.
func (h *testHarness) runCancelledTurn(attemptID, input string) {
	h.t.Helper()
	h.fake.setMode("cancel")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- h.runner.runOnce(ctx, h.username, attemptID, input, true) }()

	// Wait for the runner to have processed response.created — evidenced
	// by CurrentRunID being written into meta by handleEvent. Polling this
	// is more reliable than racing on the server-side flush signal,
	// because CreateResponse on the client side still needs to return and
	// the SSE consumer goroutine needs to dispatch the event.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if meta, _ := h.fs.LoadAttemptMeta(attemptID); meta != nil && meta.Session.CurrentRunID != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			h.t.Fatalf("runOnce returned unexpected err after cancel: %v", err)
		}
	case <-time.After(3 * time.Second):
		h.t.Fatalf("runOnce did not return after cancel")
	}
	// Runner clears CurrentRunID in the runOnce finalize block; give that
	// write a moment to land before the caller inspects meta.
	time.Sleep(50 * time.Millisecond)
}

func (h *testHarness) runCompletedTurn(attemptID, input string) {
	h.t.Helper()
	h.fake.setMode("complete")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := h.runner.runOnce(ctx, h.username, attemptID, input, false); err != nil {
		h.t.Fatalf("runOnce completed turn: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
}

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------

func TestLocalImagesFailClosedWhenCombinedPayloadIsTooLarge(t *testing.T) {
	h := newHarness(t)
	localDir := filepath.Join(h.runner.FS.UserRoot(h.username), "uploads")
	if err := os.MkdirAll(localDir, 0o700); err != nil {
		t.Fatalf("mkdir uploads: %v", err)
	}
	chunk := bytes.Repeat([]byte{0x7f}, 3*1024*1024)
	for _, name := range []string{"one.png", "two.png"} {
		if err := os.WriteFile(filepath.Join(localDir, name), chunk, 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	_, err := h.runner.responseInput(h.username, "![one](/uploads/one.png)\n![two](/uploads/two.png)")
	if err == nil || !strings.Contains(err.Error(), "combined") {
		t.Fatalf("expected combined image-size error, got %v", err)
	}
}

func TestMissingLocalImageFailsClosed(t *testing.T) {
	h := newHarness(t)
	attID := h.newAttempt()

	err := h.runner.runOnce(context.Background(), h.username, attID, "inspect\n\n![missing](/uploads/missing.png)", true)
	if err == nil || !strings.Contains(err.Error(), "missing.png") {
		t.Fatalf("expected missing local image to block dispatch, got %v", err)
	}
	if got := len(h.fake.inputs()); got != 0 {
		t.Fatalf("Hermes must not receive a request when a referenced local image is missing; got %d", got)
	}
}

func TestLocalImageMarkdownIsSentAsInputImage(t *testing.T) {
	h := newHarness(t)
	attID := h.newAttempt()

	localDir := filepath.Join(h.runner.FS.UserRoot(h.username), "uploads")
	if err := os.MkdirAll(localDir, 0o700); err != nil {
		t.Fatalf("mkdir uploads: %v", err)
	}
	imageBytes := []byte("\x89PNG\r\n\x1a\nlocal-image")
	if err := os.WriteFile(filepath.Join(localDir, "sample.png"), imageBytes, 0o600); err != nil {
		t.Fatalf("write image: %v", err)
	}

	h.runCompletedTurn(attID, "inspect this screenshot\n\n![sample](/uploads/sample.png)")

	inputs := h.fake.inputs()
	if len(inputs) != 1 {
		t.Fatalf("expected one Hermes input, got %d", len(inputs))
	}
	messages, ok := inputs[0].([]any)
	if !ok || len(messages) != 1 {
		t.Fatalf("expected one Responses user message, got %#v", inputs[0])
	}
	message, _ := messages[0].(map[string]any)
	if message["role"] != "user" {
		t.Fatalf("expected user role, got %#v", message)
	}
	parts, ok := message["content"].([]any)
	if !ok || len(parts) != 2 {
		t.Fatalf("expected text + image content parts, got %#v", message["content"])
	}
	textPart, _ := parts[0].(map[string]any)
	if textPart["type"] != "input_text" || strings.Contains(fmt.Sprint(textPart["text"]), "/uploads/sample.png") {
		t.Fatalf("local image markdown should be removed from text part: %#v", textPart)
	}
	imagePart, _ := parts[1].(map[string]any)
	imageURL, _ := imagePart["image_url"].(string)
	if imagePart["type"] != "input_image" || !strings.HasPrefix(imageURL, "data:image/png;base64,") {
		t.Fatalf("expected inline input_image data URL, got %#v", imagePart)
	}
	encoded := strings.TrimPrefix(imageURL, "data:image/png;base64,")
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || !bytes.Equal(decoded, imageBytes) {
		t.Fatalf("image data mismatch: err=%v decoded=%q", err, decoded)
	}
}

func TestBackendWorkDirIsSentAsHermesRequestMetadata(t *testing.T) {
	h := newHarness(t)
	attID := h.newAttempt()

	h.runCompletedTurn(attID, "inspect the project")

	metadata := h.fake.metadata()
	if len(metadata) != 1 {
		t.Fatalf("expected one request metadata object, got %#v", metadata)
	}
	if got := metadata[0]["hermes_workdir"]; got != "/srv/projects/haochu99" {
		t.Fatalf("hermes_workdir = %#v, want %q", got, "/srv/projects/haochu99")
	}
}

func TestSwitchAttemptTargetKeepsAttemptAndReplaysConversation(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if err := h.runner.Users.Mutate(h.username, func(u *userdir.UserConfig) error {
		u.HermesServers = []userdir.HermesServer{
			{ID: "old-backend", BaseURL: h.httpSrv.URL, Model: "old-model", MaxConcurrent: 10},
			{ID: "new-backend", BaseURL: h.httpSrv.URL, Model: "new-model", MaxConcurrent: 10},
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	h.runner.Pool.Reload([]hermes.PoolEntry{
		{ID: "old-backend", BaseURL: h.httpSrv.URL},
		{ID: "new-backend", BaseURL: h.httpSrv.URL},
	})
	task := &store.Task{ID: "switch-task-" + randSuffix(), Title: "switch model", Status: store.StatusVerify}
	if err := h.store.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	attempt := &store.Attempt{
		ID: "switch-attempt-" + randSuffix(), TaskID: task.ID,
		ServerID: "old-backend", Model: "old-model", State: store.AttemptCompleted,
	}
	if err := h.store.CreateAttempt(ctx, attempt); err != nil {
		t.Fatal(err)
	}
	if err := h.fs.SaveAttemptMeta(&store.AttemptMeta{
		ID: attempt.ID, TaskID: task.ID, ServerID: attempt.ServerID, Model: attempt.Model,
		Session: store.AttemptSession{ConversationID: attempt.ID, LatestResponseID: "old-response-id"},
	}); err != nil {
		t.Fatal(err)
	}
	for _, event := range []map[string]any{
		{"kind": "system", "event": "user_message", "input": "remember ORANGE-427"},
		{"kind": "hermes", "data": map[string]any{"type": "response.output_text.done", "text": "I will remember ORANGE-427"}},
	} {
		if _, err := h.fs.AppendEvent(attempt.ID, event); err != nil {
			t.Fatal(err)
		}
	}

	if err := h.runner.SwitchAttemptTarget(ctx, h.username, attempt.ID, "new-backend", ""); err != nil {
		t.Fatalf("SwitchAttemptTarget: %v", err)
	}
	attempts, _, err := h.store.ListAttemptsForTask(ctx, task.ID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 1 || attempts[0].ID != attempt.ID {
		t.Fatalf("switch created or replaced an Attempt: %#v", attempts)
	}
	if attempts[0].ServerID != "new-backend" || attempts[0].Model != "new-model" {
		t.Fatalf("attempt target = %s/%s, want new-backend/new-model", attempts[0].ServerID, attempts[0].Model)
	}
	meta, err := h.fs.LoadAttemptMeta(attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if meta.Session.LatestResponseID != "" {
		t.Fatalf("old backend response id survived switch: %q", meta.Session.LatestResponseID)
	}
	if len(meta.MigratedHistory) != 2 {
		t.Fatalf("migrated history = %#v", meta.MigratedHistory)
	}

	h.runCompletedTurn(attempt.ID, "what codeword did I give you?")
	histories := h.fake.histories()
	if len(histories) != 1 {
		t.Fatalf("expected one request with replay, got %#v", histories)
	}
	encoded, _ := json.Marshal(histories[0])
	if !bytes.Contains(encoded, []byte("ORANGE-427")) {
		t.Fatalf("switched Attempt lost context: %s", encoded)
	}
	if seen := h.fake.seen(); len(seen) != 1 || seen[0] != "" {
		t.Fatalf("switched Attempt reused old backend response id: %#v", seen)
	}
}

func TestExpiredChainKeepsImportedAndLocalTurnsExactlyOnce(t *testing.T) {
	h := newHarness(t)
	id := h.newAttempt()
	meta, _ := h.fs.LoadAttemptMeta(id)
	meta.MigratedHistory = []map[string]any{{"role": "user", "content": "original codeword"}, {"role": "assistant", "content": "original answer"}}
	meta.Session.LatestResponseID = "expired"
	if err := h.fs.SaveAttemptMeta(meta); err != nil {
		t.Fatal(err)
	}
	for _, event := range []map[string]any{
		{"kind": "system", "event": "conversation_migrated", "message_count": 2},
		{"kind": "system", "event": "user_message", "input": "decision"},
		{"kind": "hermes", "data": map[string]any{"type": "response.output_text.done", "text": "local answer"}},
		{"kind": "system", "event": "user_message", "input": "decision"},
	} {
		if _, err := h.fs.AppendEvent(id, event); err != nil {
			t.Fatal(err)
		}
	}
	h.runCompletedTurn(id, "decision")
	histories := h.fake.histories()
	if len(histories) != 2 || len(histories[1]) != 4 {
		t.Fatalf("404 retry must carry the imported prefix and earlier turns, not repeat the new question: %v", histories)
	}
	for i, text := range []string{"original codeword", "original answer", "decision", "local answer"} {
		if histories[1][i]["content"] != text {
			t.Fatalf("retry history: %v", histories[1])
		}
	}
}

func TestMigratedConversationHistoryIsBoundedAndKeepsLatestConclusion(t *testing.T) {
	h := newHarness(t)
	sourceID := "large-source-" + randSuffix()
	if err := h.fs.SaveAttemptMeta(&store.AttemptMeta{ID: sourceID}); err != nil {
		t.Fatal(err)
	}
	events := []map[string]any{{"kind": "system", "event": "user_message", "input": "initial-goal: preserve this"}}
	for i := 0; i < 20; i++ {
		events = append(events,
			map[string]any{"kind": "hermes", "data": map[string]any{"type": "response.output_text.done", "text": fmt.Sprintf("old-%02d:%s", i, strings.Repeat("x", migratedHistoryMessageCap))}},
			map[string]any{"kind": "system", "event": "user_message", "input": fmt.Sprintf("old-user-%02d", i)},
		)
	}
	events = append(events,
		map[string]any{"kind": "system", "event": "user_message", "input": "latest-user: deploy admin now"},
		map[string]any{"kind": "hermes", "data": map[string]any{"type": "response.output_text.done", "text": "latest-assistant: build already passed"}},
	)
	for _, event := range events {
		if _, err := h.fs.AppendEvent(sourceID, event); err != nil {
			t.Fatal(err)
		}
	}
	history, err := h.runner.migratedConversationHistory(h.username, sourceID)
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	encoded, _ := json.Marshal(history)
	for _, message := range history {
		total += len([]rune(fmt.Sprint(message["content"])))
	}
	if total > migratedHistoryMaxChars {
		t.Fatalf("migrated history chars=%d exceeds budget=%d", total, migratedHistoryMaxChars)
	}
	for _, want := range []string{"initial-goal", "latest-user", "latest-assistant"} {
		if !bytes.Contains(encoded, []byte(want)) {
			t.Fatalf("bounded history missing %q: %s", want, encoded)
		}
	}
}

// TestCancelDoesNotPersistStaleResponseID verifies the fix: when a turn is
// cancelled before response.completed fires, LatestResponseID must NOT be
// updated, so the next turn can't chain off a discarded response.
//
// Before the fix, LatestResponseID was written on response.created — the
// reproduction of the user's 404 bug is: (a) start a turn, (b) cancel
// mid-stream, (c) send another turn — Hermes rejects because the id from
// step (a) was never actually retained.
func TestCancelDoesNotPersistStaleResponseID(t *testing.T) {
	h := newHarness(t)
	attID := h.newAttempt()

	h.runCancelledTurn(attID, "first input")

	meta, err := h.fs.LoadAttemptMeta(attID)
	if err != nil || meta == nil {
		t.Fatalf("load meta: %v", err)
	}
	if meta.Session.LatestResponseID != "" {
		t.Fatalf("LatestResponseID leaked after cancel: got %q, want empty "+
			"(this is the exact bug — next turn would 404 with "+
			"'Previous response not found')", meta.Session.LatestResponseID)
	}
	// CurrentRunID may be set (ResumeOrphans relies on it) — that's fine.
	// What matters is LatestResponseID.
}

// TestCancelThenResumeNoPreviousResponseID end-to-end: cancel a turn, then
// run a second turn on the same attempt, and confirm the runner sends no
// previous_response_id on that follow-up. If the bug were present, the
// second call would be rejected with 404 by the fake server.
func TestCancelThenResumeNoPreviousResponseID(t *testing.T) {
	h := newHarness(t)
	attID := h.newAttempt()

	h.runCancelledTurn(attID, "first")
	h.runCompletedTurn(attID, "second")

	seen := h.fake.seen()
	if len(seen) != 2 {
		t.Fatalf("expected 2 requests to fake hermes, got %d (%v)", len(seen), seen)
	}
	if seen[0] != "" {
		t.Fatalf("turn 1 should have no previous_response_id, got %q", seen[0])
	}
	if seen[1] != "" {
		t.Fatalf("turn 2 leaked previous_response_id %q from cancelled turn 1 "+
			"— this would 404 against real Hermes", seen[1])
	}

	// And after the successful second turn, LatestResponseID should pin
	// to that turn's completed id.
	meta, _ := h.fs.LoadAttemptMeta(attID)
	if meta.Session.LatestResponseID == "" {
		t.Fatalf("LatestResponseID not set after completed turn")
	}
}

// TestStaleResponseIDSelfHeals covers users who were already on a buggy
// build: their meta.json already carries a stale LatestResponseID pointing
// at a cancelled response. The first turn after upgrading should hit 404,
// the runner should clear the stale id and transparently retry as a cold
// start, and the turn should succeed.
func TestStaleResponseIDSelfHeals(t *testing.T) {
	h := newHarness(t)
	attID := h.newAttempt()

	// Seed a stale id that the fake server will reject.
	meta, _ := h.fs.LoadAttemptMeta(attID)
	meta.Session.LatestResponseID = "resp_stale_deadbeef"
	if err := h.fs.SaveAttemptMeta(meta); err != nil {
		t.Fatalf("seed meta: %v", err)
	}

	h.runCompletedTurn(attID, "hello")

	seen := h.fake.seen()
	if len(seen) != 2 {
		t.Fatalf("expected 2 requests (reject + retry), got %d (%v)", len(seen), seen)
	}
	if seen[0] != "resp_stale_deadbeef" {
		t.Fatalf("first call should have tried the stale id, got %q", seen[0])
	}
	if seen[1] != "" {
		t.Fatalf("retry should drop previous_response_id, got %q", seen[1])
	}

	meta2, _ := h.fs.LoadAttemptMeta(attID)
	if meta2.Session.LatestResponseID == "resp_stale_deadbeef" {
		t.Fatalf("stale id never cleared")
	}
	if meta2.Session.LatestResponseID == "" {
		t.Fatalf("LatestResponseID should be set to the completed retry's id")
	}
}

// TestChainAfterCompletedTurn sanity-checks the happy path: two turns that
// both complete should result in turn 2 sending turn 1's completed id as
// previous_response_id — i.e. the fix doesn't break normal chaining.
func TestChainAfterCompletedTurn(t *testing.T) {
	h := newHarness(t)
	attID := h.newAttempt()

	h.runCompletedTurn(attID, "turn1")
	firstID := ""
	if meta, _ := h.fs.LoadAttemptMeta(attID); meta != nil {
		firstID = meta.Session.LatestResponseID
	}
	if firstID == "" {
		t.Fatalf("no LatestResponseID captured from completed turn 1")
	}

	h.runCompletedTurn(attID, "turn2")

	seen := h.fake.seen()
	if len(seen) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(seen))
	}
	if seen[0] != "" {
		t.Fatalf("turn 1 should cold-start, got prev=%q", seen[0])
	}
	if seen[1] != firstID {
		t.Fatalf("turn 2 should chain off %q, got %q", firstID, seen[1])
	}
}

func TestResponseFailedIsTerminalAndDoesNotAutoResume(t *testing.T) {
	h := newHarness(t)
	attID := h.newAttempt()
	h.fake.setMode("failed")

	err := h.runner.runOnce(context.Background(), h.username, attID, "too large", true)
	if err == nil {
		t.Fatal("response.failed should return an error to mark the attempt failed")
	}
	if errors.Is(err, errAbnormalDisconnect) {
		t.Fatalf("response.failed was misclassified as abnormal disconnect: %v", err)
	}
	meta, loadErr := h.fs.LoadAttemptMeta(attID)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if meta.Session.LastDisconnectReason != store.DisconnectCompleted {
		t.Fatalf("disconnect reason = %q, want terminal completed transport", meta.Session.LastDisconnectReason)
	}
}

func TestEmptyResponseCompletedIsNotSuccessful(t *testing.T) {
	h := newHarness(t)
	attID := h.newAttempt()
	h.fake.setMode("empty")

	err := h.runner.runOnce(context.Background(), h.username, attID, "do the work", true)
	if !errors.Is(err, errAbnormalDisconnect) {
		t.Fatalf("empty response must enter guarded recovery, got %v", err)
	}
	meta, loadErr := h.fs.LoadAttemptMeta(attID)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if meta.Session.LastDisconnectReason != store.DisconnectAbnormal {
		t.Fatalf("disconnect reason = %q, want abnormal", meta.Session.LastDisconnectReason)
	}
}
