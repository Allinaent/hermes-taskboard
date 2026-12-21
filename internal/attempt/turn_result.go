package attempt

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ahkimkoo/hermes-taskboard/internal/hermes"
	"github.com/ahkimkoo/hermes-taskboard/internal/store"
)

var errUnconfirmed = errors.New("turn completion not confirmed")

type turnResult struct {
	responseID string
	summary    string
	terminal   bool
	progress   bool
	textDone   bool
	toolActive bool
	failure    error
}

func finalOutput(response map[string]any) string {
	if response["output"] == nil {
		text, _ := response["output_text"].(string)
		return text
	}
	items, _ := response["output"].([]any)
	var answer strings.Builder
	for _, raw := range items {
		item, _ := raw.(map[string]any)
		if item["type"] != "message" || (item["phase"] != nil && item["phase"] != "final_answer") ||
			(item["role"] != nil && item["role"] != "assistant") ||
			(item["status"] != nil && item["status"] != "completed") {
			continue
		}
		parts, _ := item["content"].([]any)
		for _, rawPart := range parts {
			part, _ := rawPart.(map[string]any)
			if part["type"] == "output_text" {
				text, _ := part["text"].(string)
				answer.WriteString(text)
			}
		}
	}
	return answer.String()
}

func providerError(raw any) error {
	if detail, ok := raw.(map[string]any); ok {
		raw = detail["message"]
	}
	if message, ok := raw.(string); ok && message != "" {
		return errors.New(message)
	}
	return errors.New("Hermes response failed")
}

func completionError(fields map[string]any) error {
	if fields["error"] != nil || fields["status"] == "failed" || fields["failed"] == true {
		return providerError(fields["error"])
	}
	if fields["status"] != nil && fields["status"] != "completed" {
		return fmt.Errorf("%w: status=%v", errUnconfirmed, fields["status"])
	}
	if fields["completed"] == false || fields["partial"] == true || fields["interrupted"] == true || fields["incomplete_details"] != nil {
		return errUnconfirmed
	}
	return nil
}

func (turn *turnResult) observe(data map[string]any) {
	if turn.terminal {
		return
	}
	kind, _ := data["type"].(string)
	if kind == "" {
		kind, _ = data["event"].(string)
	}
	response, _ := data["response"].(map[string]any)
	switch kind {
	case "response.created":
		turn.responseID, _ = response["id"].(string)
		return
	case "response.output_text.delta", "response.output_text.done":
		turn.progress = turn.progress || data["delta"] != nil || data["text"] != nil
		turn.textDone = turn.textDone || kind == "response.output_text.done"
		return
	case "response.output_item.added", "response.output_item.done":
		item, _ := data["item"].(map[string]any)
		if item["type"] == "function_call" || item["type"] == "function_call_output" {
			turn.toolActive = true
		}
		turn.progress = true
		return
	case "response.failed", "run.failed", "error":
		detail := response["error"]
		if detail == nil {
			detail = data["error"]
		}
		turn.failure = providerError(detail)
	case "response.incomplete", "response.cancelled", "response.canceled", "run.cancelled", "run.canceled", "run.interrupted", "run.incomplete":
		turn.failure = fmt.Errorf("%w: %s", errUnconfirmed, kind)
	case "response.completed":
		if turn.failure = completionError(data); turn.failure == nil {
			turn.completeResponse(data, response)
		}
	case "run.completed":
		turn.summary, _ = data["output"].(string)
		turn.failure = completionError(data)
		if turn.failure == nil && (data["completed"] != true || strings.TrimSpace(turn.summary) == "") {
			turn.failure = errUnconfirmed
		}
	default:
		return
	}
	turn.terminal = true
}

func (turn *turnResult) completeResponse(data, response map[string]any) {
	id, _ := response["id"].(string)
	if turn.failure = completionError(response); turn.failure != nil {
		return
	}
	if id == "" || (turn.responseID != "" && turn.responseID != id) {
		turn.failure = fmt.Errorf("%w: missing or mismatched response ID", errUnconfirmed)
		return
	}
	turn.responseID = id
	turn.summary = finalOutput(response)
	if response["output"] == nil && response["output_text"] == nil {
		turn.summary, _ = data["output_text"].(string)
	}
	if strings.TrimSpace(turn.summary) == "" {
		turn.failure = fmt.Errorf("%w: no final answer", errUnconfirmed)
		if !turn.progress && data["output_text"] == "" && response["output"] == nil {
			turn.failure = errAbnormalDisconnect
		}
	}
}

func (r *Runner) consumeTurn(ctx context.Context, username, attemptID string, client *hermes.Client, runID string, resumed bool, read func(hermes.EventHandler) error) error {
	var turn turnResult
	var streamErr error
	if read != nil {
		streamErr = read(func(event hermes.Event) bool {
			if id, _ := event.Data["run_id"].(string); runID != "" && id != "" && id != runID {
				return true
			}
			r.handleEvent(username, attemptID, event)
			turn.observe(event.Data)
			return !turn.terminal
		})
	} else {
		turn.responseID = runID
	}
	if ctx.Err() == nil && !turn.terminal && turn.responseID != "" {
		stored, err := client.GetResponse(ctx, turn.responseID)
		if err == nil {
			status, _ := stored["status"].(string)
			turn.observe(map[string]any{"type": "response." + status, "response": stored})
		} else {
			streamErr = err
		}
	}
	r.logSystemEvent(username, attemptID, "run_end", map[string]any{
		"run_id": runID, "err": errStr(streamErr), "resumed": resumed,
	})
	fs := r.FS.Get(username)
	meta, err := fs.LoadAttemptMeta(attemptID)
	if err != nil || meta == nil {
		return errors.New("cannot load turn metadata")
	}
	meta.Session.CurrentRunID = ""
	meta.Session.LastDisconnectAt = time.Now().Unix()
	meta.Session.LastDisconnectReason = store.DisconnectCompleted
	switch {
	case ctx.Err() != nil:
		meta.Session.LastDisconnectReason = store.DisconnectCancelled
		turn.failure = nil
	case !turn.terminal && (resumed || turn.progress || turn.responseID != ""):
		turn.failure = errUnconfirmed
	case !turn.terminal || errors.Is(turn.failure, errAbnormalDisconnect):
		if turn.terminal {
			r.logSystemEvent(username, attemptID, "empty_response", map[string]any{"run_id": runID})
		}
		meta.Session.LastDisconnectReason = store.DisconnectAbnormal
		r.logSystemEvent(username, attemptID, "abnormal_disconnect", map[string]any{"run_id": runID, "err": errStr(streamErr)})
		turn.failure = errAbnormalDisconnect
	case turn.failure == nil:
		if !turn.textDone {
			r.logSystemEvent(username, attemptID, "response_recovered", map[string]any{"text": turn.summary})
		}
		if turn.responseID != "" {
			meta.Session.LatestResponseID = turn.responseID
		}
		meta.Summary = turn.summary
		meta.LastFailure = nil
		meta.Session.ContinueResumeCount = 0
	}
	if turn.failure != nil && !errors.Is(turn.failure, errAbnormalDisconnect) {
		kind := "response_failed"
		if errors.Is(turn.failure, errUnconfirmed) {
			kind = "unconfirmed"
			meta.Session.LastDisconnectReason = store.DisconnectUnconfirmed
		}
		meta.LastFailure = &store.AttemptFailure{
			Kind: kind, Message: turn.failure.Error(), ToolActive: turn.toolActive,
			Retryable: kind == "response_failed" && isRetryableProviderFailure(turn.failure.Error()),
		}
	}
	if err := fs.SaveAttemptMeta(meta); err != nil {
		return err
	}
	return turn.failure
}
