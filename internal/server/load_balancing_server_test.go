package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ahkimkoo/hermes-taskboard/internal/auth"
	"github.com/ahkimkoo/hermes-taskboard/internal/hermes"
	"github.com/ahkimkoo/hermes-taskboard/internal/userdir"
)

func TestServerAPIStoresBackendModelAndLoadBalanceWeight(t *testing.T) {
	h := newTestServer(t)
	body := []byte(`{
		"id":"codex",
		"name":"OpenAI Codex",
		"base_url":"http://127.0.0.1:8643",
		"model":"openai-codex/gpt-5.4",
		"workdir":"/srv/projects/haochu99",
		"load_balance_weight":3,
		"max_concurrent":4
	}`)
	req := httptest.NewRequest(http.MethodPost, "/api/servers", bytes.NewReader(body)).WithContext(auth.WithUser(context.Background(), h.admin))
	w := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("create server status=%d body=%s", w.Code, w.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/api/servers", nil).WithContext(auth.WithUser(context.Background(), h.admin))
	w = httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(w, req)
	var got struct {
		Servers []struct {
			ID                string `json:"id"`
			Model             string `json:"model"`
			WorkDir           string `json:"workdir"`
			LoadBalanceWeight int    `json:"load_balance_weight"`
		} `json:"servers"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Servers) != 1 || got.Servers[0].Model != "openai-codex/gpt-5.4" || got.Servers[0].WorkDir != "/srv/projects/haochu99" || got.Servers[0].LoadBalanceWeight != 3 {
		t.Fatalf("server DTO = %#v", got.Servers)
	}
}

func TestServerAPIRejectsNonPositiveLoadBalanceWeight(t *testing.T) {
	h := newTestServer(t)
	body := []byte(`{"id":"bad","base_url":"http://127.0.0.1:8643","model":"gpt-5.4","load_balance_weight":-1}`)
	req := httptest.NewRequest(http.MethodPost, "/api/servers", bytes.NewReader(body)).WithContext(auth.WithUser(context.Background(), h.admin))
	w := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestServerAPIListsAllAdvertisedModels(t *testing.T) {
	h := newTestServer(t)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"gpt-5.6-sol","root":"gpt-5.6-sol"},{"id":"astra-63","root":"gpt-6.3-astra"}]}`))
	}))
	defer gateway.Close()
	body := []byte(`{"id":"models-srv","base_url":"` + gateway.URL + `","model":"gpt-5.6-sol"}`)
	req := httptest.NewRequest(http.MethodPost, "/api/servers", bytes.NewReader(body)).WithContext(auth.WithUser(context.Background(), h.admin))
	w := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", w.Code, w.Body.String())
	}
	h.srv.Pool.Reload([]hermes.PoolEntry{{ID: "models-srv", BaseURL: gateway.URL}})
	req = httptest.NewRequest(http.MethodGet, "/api/servers/models-srv/models", nil).WithContext(auth.WithUser(context.Background(), h.admin))
	w = httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("catalog: %d %s", w.Code, w.Body.String())
	}
	var catalog struct {
		Models []struct{ ID, Root string } `json:"models"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &catalog); err != nil {
		t.Fatal(err)
	}
	if len(catalog.Models) != 2 || catalog.Models[1].ID != "astra-63" {
		t.Fatalf("unexpected model catalog: %#v", catalog.Models)
	}
}

func TestServerAPIListsAuthenticatedHermesProviders(t *testing.T) {
	h := newTestServer(t)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/models":
			_, _ = w.Write([]byte(`{"data":[{"id":"gpt-5.6-sol","root":"gpt-5.6-sol"}]}`))
		case "/api/model/options":
			_, _ = w.Write([]byte(`{"providers":[{"slug":"custom:ding-gpt","name":"ding-gpt","authenticated":true,"models":["gpt-5.6-sol","gpt-6.3-astra"]},{"slug":"openrouter","name":"OpenRouter","authenticated":false,"models":["should-not-appear"]}]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer gateway.Close()
	h.srv.Pool.Reload([]hermes.PoolEntry{{ID: "provider-srv", BaseURL: gateway.URL}})
	admin, ok := h.users.Get(h.admin.Username)
	if !ok {
		t.Fatal("admin user missing")
	}
	admin.HermesServers = []userdir.HermesServer{{ID: "provider-srv", BaseURL: gateway.URL, Model: "gpt-5.6-sol", MaxConcurrent: 10}}
	if err := h.users.Save(admin); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/servers/provider-srv/models", nil).WithContext(auth.WithUser(context.Background(), h.admin))
	w := httptest.NewRecorder()
	h.srv.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("catalog: %d %s", w.Code, w.Body.String())
	}
	var catalog struct {
		Models []struct {
			ID           string `json:"id"`
			Root         string `json:"root"`
			Provider     string `json:"provider"`
			ProviderName string `json:"provider_name"`
		} `json:"models"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &catalog); err != nil {
		t.Fatal(err)
	}
	if len(catalog.Models) != 2 || catalog.Models[0].ID != "custom:ding-gpt::gpt-5.6-sol" || catalog.Models[0].ProviderName != "ding-gpt" || catalog.Models[1].ID != "custom:ding-gpt::gpt-6.3-astra" {
		t.Fatalf("unexpected authenticated provider catalog: %#v", catalog.Models)
	}
}
