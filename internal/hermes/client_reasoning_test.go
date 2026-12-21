package hermes

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCreateResponseSendsReasoningEffortAsModelOptions(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &got)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer srv.Close()
	c := NewClient("test", srv.URL, "")
	result, err := c.CreateResponse(context.Background(), ResponseRequest{Model: "hermes-agent", ReasoningEffort: "high", Input: "hi", Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	if result.RawStream != nil {
		result.RawStream.Close()
	}
	opts, ok := got["model_options"].(map[string]any)
	if !ok {
		t.Fatalf("model_options missing: %#v", got)
	}
	reasoning, ok := opts["reasoning"].(map[string]any)
	if !ok || reasoning["effort"] != "high" {
		t.Fatalf("reasoning options: %#v", opts)
	}
}

func TestCreateResponseSplitsQualifiedProviderModel(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &got)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer srv.Close()
	c := NewClient("test", srv.URL, "")
	result, err := c.CreateResponse(context.Background(), ResponseRequest{
		Model: "ding-gpt::gpt-6.3-astra", Input: "hi", Stream: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.RawStream != nil {
		result.RawStream.Close()
	}
	if got["model"] != "gpt-6.3-astra" || got["provider"] != "ding-gpt" {
		t.Fatalf("qualified target was not split: %#v", got)
	}
}

func TestCreateResponseStripsQualifiedModelWhenProviderAlreadySet(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &got)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer srv.Close()
	c := NewClient("test", srv.URL, "")
	result, err := c.CreateResponse(context.Background(), ResponseRequest{
		Model: "ding-gpt::gpt-6.3-astra", Provider: "ding-gpt", Input: "hi", Stream: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.RawStream != nil {
		result.RawStream.Close()
	}
	if got["model"] != "gpt-6.3-astra" || got["provider"] != "ding-gpt" {
		t.Fatalf("qualified target with explicit provider was not split: %#v", got)
	}
}

func TestQualifiedCustomProviderRemainsCustomQualified(t *testing.T) {
	model, provider := qualifiedModelTarget("custom:ding-gpt::gpt-6.3-astra", "")
	if model != "gpt-6.3-astra" || provider != "custom:ding-gpt" {
		t.Fatalf("target=%q provider=%q", model, provider)
	}
}

func TestQualifiedCustomProviderWinsOverBareProvider(t *testing.T) {
	model, provider := qualifiedModelTarget("custom:ding-gpt::gpt-6.3-astra", "ding-gpt")
	if model != "gpt-6.3-astra" || provider != "custom:ding-gpt" {
		t.Fatalf("target=%q provider=%q", model, provider)
	}
}
