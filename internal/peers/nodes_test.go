package peers

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func nodesServer(t *testing.T, status int, reply string) (*NodesControl, *recorded) {
	t.Helper()
	rec := &recorded{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.method, rec.path = r.Method, r.URL.EscapedPath()
		rec.auth, rec.accept = r.Header.Get("Authorization"), r.Header.Get("Accept")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(srv.Close)
	return &NodesControl{BaseURL: srv.URL + "/", Client: &http.Client{Transport: headerTransport{}}}, rec
}

func TestNodesList(t *testing.T) {
	s, rec := nodesServer(t, http.StatusOK, `[
		{"id":"00000000-0000-4000-8000-000000000001","name":null,"target":"ubuntu-16gb-fsn1-1"},
		{"id":"00000000-0000-4000-8000-000000000002","target":""},
		{"id":"","target":"nameless"}
	]`)
	list, err := s.Nodes(context.Background())
	if err != nil || len(list) != 1 || list[0] != (Node{ID: "00000000-0000-4000-8000-000000000001", Name: "ubuntu-16gb-fsn1-1"}) {
		t.Fatalf("nodes = %+v, %v", list, err)
	}
	if rec.method != http.MethodGet || rec.path != "/nodes/api/nodes" || rec.auth != "Bearer a-service-token" || rec.accept != "application/json" {
		t.Errorf("request = %+v", rec)
	}

	empty, _ := nodesServer(t, http.StatusOK, `[]`)
	list, err = empty.Nodes(context.Background())
	if err != nil || len(list) != 0 {
		t.Fatalf("empty = %+v, %v", list, err)
	}

	refused, _ := nodesServer(t, http.StatusServiceUnavailable, "busy")
	forbidden, _ := nodesServer(t, http.StatusForbidden, "no")
	broken, _ := nodesServer(t, http.StatusOK, `{`)
	for _, s := range []*NodesControl{{}, {BaseURL: closedURL(t)}, {BaseURL: "http://bad host"}, refused, forbidden, broken} {
		if _, err := s.Nodes(context.Background()); err == nil {
			t.Errorf("%+v: no error", s)
		}
	}
}

type tokenText string

func (t tokenText) Token(context.Context) (string, error) { return string(t), nil }

// The host of nodes-control is none of the project qits, so the bearer needs a permission of its own.
func TestNodesControlGetsTheBearer(t *testing.T) {
	s, rec := nodesServer(t, http.StatusOK, `[]`)
	if _, err := NewNodesControl(strings.TrimRight(s.BaseURL, "/"), tokenText("minted"), time.Second).Nodes(context.Background()); err != nil || rec.auth != "Bearer minted" {
		t.Fatalf("%v, authorization %q", err, rec.auth)
	}
}
