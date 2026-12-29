package peers

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func systemServer(t *testing.T, status int, reply string) (*SystemTargets, *recorded) {
	t.Helper()
	rec := &recorded{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.method, rec.path = r.Method, r.URL.EscapedPath()
		rec.auth, rec.accept = r.Header.Get("Authorization"), r.Header.Get("Accept")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(srv.Close)
	return &SystemTargets{BaseURL: srv.URL + "/system/api/", Client: &http.Client{Transport: headerTransport{}}}, rec
}

func TestSystemTargetsList(t *testing.T) {
	s, rec := systemServer(t, http.StatusOK, `[
		{"id":"00000000-0000-4000-8000-000000000001","name":"ubuntu-16gb-fsn1-1"},
		{"id":"00000000-0000-4000-8000-000000000002","name":""},
		{"id":"","name":"nameless"}
	]`)
	list, err := s.Targets(context.Background())
	if err != nil || len(list) != 1 || list[0] != (Target{ID: "00000000-0000-4000-8000-000000000001", Name: "ubuntu-16gb-fsn1-1"}) {
		t.Fatalf("targets = %+v, %v", list, err)
	}
	if rec.method != http.MethodGet || rec.path != "/system/api/targets" || rec.auth != "Bearer a-service-token" || rec.accept != "application/json" {
		t.Errorf("request = %+v", rec)
	}

	empty, _ := systemServer(t, http.StatusOK, `[]`)
	list, err = empty.Targets(context.Background())
	if err != nil || len(list) != 0 {
		t.Fatalf("empty = %+v, %v", list, err)
	}

	refused, _ := systemServer(t, http.StatusServiceUnavailable, "busy")
	forbidden, _ := systemServer(t, http.StatusForbidden, "no")
	broken, _ := systemServer(t, http.StatusOK, `{`)
	for _, s := range []*SystemTargets{{}, {BaseURL: closedURL(t)}, {BaseURL: "http://bad host"}, refused, forbidden, broken} {
		if _, err := s.Targets(context.Background()); err == nil {
			t.Errorf("%+v: no error", s)
		}
	}
}
