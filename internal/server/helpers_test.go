package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"

	"qits.wohlben.eu/qits-integrations-golib/health"
	"qits.wohlben.eu/qits-observability-goservice/internal/server"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

func TestMain(m *testing.M) { testkit.Main(m) }

const (
	protobufCT = "application/x-protobuf"
	ingestBase = "/observability/api/otel/v1/"
	queryBase  = "/observability/api/telemetry"
	issuesBase = "/observability/api/error-issues"
	rulesBase  = "/observability/api/rules"
)

// depsOf is the Deps testkit.Start wired, so a test can vary one of them
// (a forwarder, a small queue, a body ceiling) and keep the rest.
func depsOf(env *testkit.Env) server.Deps {
	return server.Deps{
		Auth:            env.Idp.Validator(),
		Ring:            env.Ring,
		Query:           env.Query,
		Shedder:         env.Shedder,
		LiveFeed:        env.LiveFeed,
		Fingerprinter:   env.Fingerprinter,
		IssueStore:      env.IssueStore,
		IssueAgg:        env.IssueAgg,
		Rules:           env.Rules,
		Memory:          env.Memory,
		Probes:          &health.Registry{},
		WorkspaceIngest: true,
		Environment:     "dev",
		Now:             env.Clock.Now,
	}
}

// serve starts server.New(d) for the duration of t and returns its base URL.
func serve(t *testing.T, d server.Deps) string {
	t.Helper()
	srv := httptest.NewServer(server.New(d))
	t.Cleanup(srv.Close)
	return srv.URL
}

// client is one caller of one server: a base URL and an Authorization value ("" for none).
type client struct {
	t    *testing.T
	base string
	auth string
}

func as(t *testing.T, base, token string) client {
	c := client{t: t, base: base}
	if token != "" {
		c.auth = "Bearer " + token
	}
	return c
}

func anon(t *testing.T, base string) client { return client{t: t, base: base} }

// svc is the service name, sending with its own client's token.
func svc(t *testing.T, env *testkit.Env, base, name string) client {
	return as(t, base, env.Idp.Mint(t, "dev-"+name, "qits:system"))
}

// inWorkspace is a program in w, a workspace whose token names it.
func inWorkspace(t *testing.T, env *testkit.Env, base string, w workspace) client {
	return as(t, base, env.Idp.MintWith(t, "dyn-workspace", map[string]any{
		"context_kind": "workspace", "project": w.projectID, "workspace": w.project + "/" + w.repository + "/" + w.id,
	}, "qits:agent"))
}

// inContract is a program in a workspace of the project testkit.ProjectSlug.
func inContract(t *testing.T, env *testkit.Env, base, repository, id string) client {
	return inWorkspace(t, env, base, workspace{testkit.ProjectID, testkit.ProjectSlug, repository, id, false})
}

// hold puts metrics where the ingest puts them. A workspace's are not taken
// there, but reads still answer for one that has some.
func hold(t *testing.T, env *testkit.Env, req *colmetricspb.ExportMetricsServiceRequest) {
	t.Helper()
	points := telemetry.DecodeMetrics(req, env.Clock.Now().UnixMilli())
	if err := env.Ring.AddMetrics(context.Background(), points); err != nil {
		t.Fatal(err)
	}
	env.LiveFeed.PublishMetrics(points)
	env.Rules.Offer(points)
	env.Memory.Offer(points)
}

type reply struct {
	status int
	header http.Header
	raw    []byte
}

// json decodes the body; a non-JSON body decodes to nil.
func (r reply) json() any {
	var v any
	_ = json.Unmarshal(r.raw, &v)
	return v
}

func (r reply) message() string {
	m, _ := r.json().(map[string]any)
	s, _ := m["message"].(string)
	return s
}

func (c client) do(method, path, contentType string, body []byte, hdr map[string]string) reply {
	c.t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, c.base+path, rd)
	if err != nil {
		c.t.Fatal(err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if c.auth != "" {
		req.Header.Set("Authorization", c.auth)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return reply{status: resp.StatusCode, header: resp.Header, raw: raw}
}

func (c client) get(path string) reply { c.t.Helper(); return c.do(http.MethodGet, path, "", nil, nil) }

func (c client) post(path, contentType string, body []byte) reply {
	c.t.Helper()
	return c.do(http.MethodPost, path, contentType, body, nil)
}

// ingest posts an OTLP protobuf export and requires 200.
func (c client) ingest(signal string, body []byte) {
	c.t.Helper()
	if r := c.post(ingestBase+signal, protobufCT, body); r.status != http.StatusOK {
		c.t.Fatalf("ingest %s: want 200, got %d: %s", signal, r.status, r.raw)
	}
}

// ok GETs path, requires 200 and answers the decoded body.
func (c client) ok(path string) any {
	c.t.Helper()
	r := c.get(path)
	if r.status != http.StatusOK {
		c.t.Fatalf("GET %s: want 200, got %d: %s", path, r.status, r.raw)
	}
	return r.json()
}

func (c client) status(path string, want int) reply {
	c.t.Helper()
	r := c.get(path)
	if r.status != want {
		c.t.Fatalf("GET %s: want %d, got %d: %s", path, want, r.status, r.raw)
	}
	return r
}

// at walks decoded JSON: a string indexes an object, an int an array. A
// missing step answers nil.
func at(v any, path ...any) any {
	for _, p := range path {
		switch k := p.(type) {
		case string:
			m, ok := v.(map[string]any)
			if !ok {
				return nil
			}
			v = m[k]
		case int:
			a, ok := v.([]any)
			if !ok || k < 0 || k >= len(a) {
				return nil
			}
			v = a[k]
		}
	}
	return v
}

func size(v any, path ...any) int {
	a, _ := at(v, path...).([]any)
	return len(a)
}

// find answers the first element of the array at path whose key equals val.
func find(v any, key string, val any, path ...any) any {
	a, _ := at(v, path...).([]any)
	for _, e := range a {
		if at(e, key) == val {
			return e
		}
	}
	return nil
}

// pluck answers key of every element of the array at path.
func pluck(v any, key string, path ...any) []any {
	a, _ := at(v, path...).([]any)
	out := make([]any, 0, len(a))
	for _, e := range a {
		out = append(out, at(e, key))
	}
	return out
}

func contains(list []any, want any) bool {
	for _, e := range list {
		if e == want {
			return true
		}
	}
	return false
}

// eq compares a decoded JSON value with want, numbers as float64.
func eq(t *testing.T, what string, got, want any) {
	t.Helper()
	switch w := want.(type) {
	case int:
		want = float64(w)
	case int64:
		want = float64(w)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s: want %v, got %v", what, want, got)
	}
}

func num(v any) float64 {
	f, _ := v.(float64)
	return f
}

func mustContain(t *testing.T, what, s, sub string) {
	t.Helper()
	if !strings.Contains(s, sub) {
		t.Fatalf("%s: %q does not contain %q", what, s, sub)
	}
}
