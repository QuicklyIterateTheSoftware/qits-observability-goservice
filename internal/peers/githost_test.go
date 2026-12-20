package peers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type fixedToken string

func (f fixedToken) Token(context.Context) (string, error) { return string(f), nil }

// A githost on a plain-http wire alias (the default when no domain is known,
// and any configured QITS_OBSERVABILITY_GITHOST_URL) must get the bearer:
// without it every rule read answered 401 and no metric rule ever loaded
// (qits-4266).
func TestNewGitHostBlobsSendsBearerToConfiguredPlainHTTPOrigin(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		if got != "Bearer svc-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set(CommitSHAHeader, "abc123")
		_, _ = w.Write([]byte("rules: []\n"))
	}))
	defer srv.Close()

	g := NewGitHostBlobs(srv.URL, fixedToken("svc-token"), time.Second)
	blob, err := g.Read(context.Background(), "qits", "qits-system-goservice", "2026.1220.1", ".config/qits/observability.yml")
	if err != nil {
		t.Fatalf("read: %v (Authorization sent: %q)", err, got)
	}
	if blob == nil || blob.CommitSHA != "abc123" || blob.Text != "rules: []\n" {
		t.Fatalf("unexpected blob %+v", blob)
	}
}

// The bearer goes to the configured origin only, never to another host.
func TestNewGitHostBlobsKeepsBearerFromOtherOrigins(t *testing.T) {
	var got string
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusNotFound)
	}))
	defer other.Close()

	g := NewGitHostBlobs("http://dev-qits-githost-goservice:8080", fixedToken("svc-token"), time.Second)
	g.BaseURL = other.URL
	if _, err := g.Read(context.Background(), "qits", "r", "v", "f.yml"); err != nil {
		t.Fatalf("read: %v", err)
	}
	if got != "" {
		t.Fatalf("bearer leaked to another origin: %q", got)
	}
}
