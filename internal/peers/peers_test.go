package peers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// closedURL is an origin nothing listens on.
func closedURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.NotFoundHandler())
	u := srv.URL
	srv.Close()
	return u
}

// The read is getBlob by project and repository name at the tag ref, the
// rev's slashes escaped into one path segment (GitHostConsumerPactTest).
func TestGitHostReadsDeclaredFileWithItsCommit(t *testing.T) {
	var path, auth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path, auth = r.URL.EscapedPath(), r.Header.Get("Authorization")
		w.Header().Set(CommitSHAHeader, " deadbeef ")
		_, _ = io.WriteString(w, "deployments: []\n")
	}))
	defer srv.Close()

	g := NewGitHostBlobs(srv.URL+"/", fixedToken("a-service-token"), 0)
	if g.Client.Timeout != 30*time.Second {
		t.Fatalf("a non-positive timeout must default to 30s, got %v", g.Client.Timeout)
	}
	blob, err := g.Read(context.Background(), "qits", "qits-ci-service", "2026.1220.1", ".config/qits/deployments.yml")
	if err != nil {
		t.Fatal(err)
	}
	if path != "/git/qits/qits-ci-service/blob/refs%2Ftags%2F2026.1220.1/.config/qits/deployments.yml" {
		t.Fatalf("path = %s", path)
	}
	if auth != "Bearer a-service-token" {
		t.Fatalf("auth = %q", auth)
	}
	if blob == nil || blob.CommitSHA != "deadbeef" || blob.Text != "deployments: []\n" {
		t.Fatalf("blob = %+v", blob)
	}
}

func TestGitHostMissingFileIsNoFile(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	blob, err := (&GitHostBlobs{BaseURL: srv.URL}).ReadAt(context.Background(), "qits", "r", "main", "f.yml")
	if blob != nil || err != nil {
		t.Fatalf("a 404 is no file: %+v %v", blob, err)
	}
}

func TestGitHostErrors(t *testing.T) {
	for _, tc := range []struct {
		status    int
		retryable bool
	}{
		{500, true}, {503, true}, {401, true}, {403, true}, {408, true}, {429, true},
		{400, false}, {409, false}, {302, false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
		}))
		_, err := (&GitHostBlobs{BaseURL: srv.URL, Client: &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}}).ReadAt(context.Background(), "p", "r", "main", "f")
		srv.Close()
		var re *ReadError
		if !errors.As(err, &re) || re.Retryable != tc.retryable || !strings.Contains(re.Error(), "answered") {
			t.Errorf("status %d: err = %v, want retryable=%v", tc.status, err, tc.retryable)
		}
	}

	var re *ReadError
	_, err := (&GitHostBlobs{BaseURL: "  "}).ReadAt(context.Background(), "p", "r", "main", "f")
	if !errors.As(err, &re) || !re.Retryable || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("unconfigured: %v", err)
	}
	_, err = (&GitHostBlobs{BaseURL: closedURL(t)}).ReadAt(context.Background(), "p", "r", "main", "f")
	if !errors.As(err, &re) || !re.Retryable {
		t.Fatalf("unreachable must be retryable: %v", err)
	}
	_, err = (&GitHostBlobs{BaseURL: "http://bad host"}).ReadAt(context.Background(), "p", "r", "main", "f")
	if !errors.As(err, &re) || re.Retryable {
		t.Fatalf("an unbuildable request is not retryable: %v", err)
	}
}

// A body cut short mid-read is a retryable read error.
func TestGitHostTruncatedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = io.WriteString(w, "short")
	}))
	defer srv.Close()
	var re *ReadError
	_, err := (&GitHostBlobs{BaseURL: srv.URL}).ReadAt(context.Background(), "p", "r", "main", "f")
	if !errors.As(err, &re) || !re.Retryable || !strings.Contains(err.Error(), "reading body") {
		t.Fatalf("err = %v", err)
	}
}

// headerTransport stands in for the service's bearer transport.
type headerTransport struct{}

func (headerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer a-service-token")
	return http.DefaultTransport.RoundTrip(r)
}

type recorded struct {
	method, path, auth, accept, ctype string
	body                              map[string]any
}

func projectsServer(t *testing.T, status int, reply string) (*ProjectsIssueDoors, *recorded) {
	t.Helper()
	rec := &recorded{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec.method, rec.path = r.Method, r.URL.EscapedPath()
		rec.auth, rec.accept, rec.ctype = r.Header.Get("Authorization"), r.Header.Get("Accept"), r.Header.Get("Content-Type")
		_ = json.NewDecoder(r.Body).Decode(&rec.body)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(srv.Close)
	return &ProjectsIssueDoors{BaseURL: srv.URL + "/projects/api/", Client: &http.Client{Transport: headerTransport{}}}, rec
}

// createWork: an ISSUE is filed and its qualifiedId read (ProjectsConsumerPactTest).
func TestProjectsOpenFilesIssue(t *testing.T) {
	doors, rec := projectsServer(t, http.StatusCreated, `{"qualifiedId":"qits-42"}`)
	id, err := doors.Open(context.Background(), "qits", "CRIT: disk", "free bytes below crit")
	if err != nil || id != "qits-42" {
		t.Fatalf("open = %q, %v", id, err)
	}
	if rec.method != http.MethodPost || rec.path != "/projects/api/work" || rec.auth != "Bearer a-service-token" ||
		rec.accept != "application/json" || rec.ctype != "application/json" {
		t.Fatalf("request = %+v", rec)
	}
	if rec.body["archetype"] != "ISSUE" || rec.body["project"] != "qits" || rec.body["title"] != "CRIT: disk" ||
		rec.body["description"] != "free bytes below crit" {
		t.Fatalf("body = %v", rec.body)
	}
	if _, ok := rec.body["relatedTo"]; ok {
		t.Fatalf("relatedTo must be omitted when empty: %v", rec.body)
	}

	doors, rec = projectsServer(t, http.StatusCreated, `{"qualifiedId":"qits-43"}`)
	if id, err := doors.OpenWithRelated(context.Background(), "qits", "t", "d", "qits-7"); err != nil || id != "qits-43" {
		t.Fatalf("open related = %q, %v", id, err)
	}
	if rec.body["relatedTo"] != "qits-7" {
		t.Fatalf("relatedTo = %v", rec.body)
	}
}

func TestProjectsOpenErrors(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		reply  string
		want   string
	}{
		"forbidden":   {403, "  no\n\tway  ", "answered 403 to POST /work: no way"},
		"ok not 201":  {200, `{"qualifiedId":"x"}`, "answered 200"},
		"bad json":    {201, `{`, "without qualifiedId"},
		"blank id":    {201, `{"qualifiedId":"  "}`, "without qualifiedId"},
		"long detail": {500, strings.Repeat("x", 400), strings.Repeat("x", 300) + "…"},
	} {
		t.Run(name, func(t *testing.T) {
			doors, _ := projectsServer(t, tc.status, tc.reply)
			_, err := doors.Open(context.Background(), "qits", "t", "d")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
	if _, err := (&ProjectsIssueDoors{}).Open(context.Background(), "p", "t", "d"); err == nil {
		t.Fatal("unconfigured must fail")
	}
	if _, err := (&ProjectsIssueDoors{BaseURL: closedURL(t)}).Open(context.Background(), "p", "t", "d"); err == nil ||
		!strings.Contains(err.Error(), "could not POST") {
		t.Fatalf("unreachable: %v", err)
	}
	if _, err := (&ProjectsIssueDoors{BaseURL: "http://bad host"}).Open(context.Background(), "p", "t", "d"); err == nil {
		t.Fatal("unbuildable request must fail")
	}
}

// addWorkComment: a 200 is a comment written, a 404 a vanished issue.
func TestProjectsComment(t *testing.T) {
	doors, rec := projectsServer(t, http.StatusOK, `{}`)
	ok, err := doors.Comment(context.Background(), "qits/42", "left CRIT")
	if !ok || err != nil {
		t.Fatalf("comment = %v, %v", ok, err)
	}
	if rec.path != "/projects/api/work/qits%2F42/comments" || rec.body["body"] != "left CRIT" || rec.auth == "" {
		t.Fatalf("request = %+v", rec)
	}

	doors, _ = projectsServer(t, http.StatusNotFound, ``)
	if ok, err := doors.Comment(context.Background(), "qits-42", "x"); ok || err != nil {
		t.Fatalf("404 = %v, %v", ok, err)
	}
	doors, _ = projectsServer(t, http.StatusInternalServerError, `boom`)
	if ok, err := doors.Comment(context.Background(), "qits-42", "x"); ok || err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("500 = %v, %v", ok, err)
	}
	if _, err := (&ProjectsIssueDoors{}).Comment(context.Background(), "q", "x"); err == nil {
		t.Fatal("unconfigured must fail")
	}
	if _, err := (&ProjectsIssueDoors{BaseURL: closedURL(t)}).Comment(context.Background(), "q", "x"); err == nil {
		t.Fatal("unreachable must fail")
	}
	if _, err := (&ProjectsIssueDoors{BaseURL: "http://bad host"}).Comment(context.Background(), "q", "x"); err == nil {
		t.Fatal("unbuildable request must fail")
	}
}

// setWorkStatus: a 200 is a resolve; 404 and 409 are "nothing to resolve".
func TestProjectsResolve(t *testing.T) {
	doors, rec := projectsServer(t, http.StatusOK, `{}`)
	ok, err := doors.Resolve(context.Background(), "qits-42", "the rule left CRIT")
	if !ok || err != nil {
		t.Fatalf("resolve = %v, %v", ok, err)
	}
	if rec.path != "/projects/api/work/qits-42/status" || rec.body["target"] != "RESOLVED" || rec.body["reason"] != "the rule left CRIT" {
		t.Fatalf("request = %+v", rec)
	}
	for _, st := range []int{http.StatusNotFound, http.StatusConflict} {
		doors, _ = projectsServer(t, st, ``)
		if ok, err := doors.Resolve(context.Background(), "qits-42", "r"); ok || err != nil {
			t.Fatalf("%d = %v, %v", st, ok, err)
		}
	}
	doors, _ = projectsServer(t, http.StatusBadGateway, `upstream`)
	if ok, err := doors.Resolve(context.Background(), "qits-42", "r"); ok || err == nil || !strings.Contains(err.Error(), "502") {
		t.Fatalf("502 = %v, %v", ok, err)
	}
	if _, err := (&ProjectsIssueDoors{}).Resolve(context.Background(), "q", "r"); err == nil {
		t.Fatal("unconfigured must fail")
	}
	if _, err := (&ProjectsIssueDoors{BaseURL: closedURL(t)}).Resolve(context.Background(), "q", "r"); err == nil {
		t.Fatal("unreachable must fail")
	}
	if _, err := (&ProjectsIssueDoors{BaseURL: "http://bad host"}).Resolve(context.Background(), "q", "r"); err == nil {
		t.Fatal("unbuildable request must fail")
	}
}

func TestProjectsList(t *testing.T) {
	p, rec := projectsServer(t, 200, `{"entries":[{"project":{"id":"7","slug":"qits","name":"Qits"}},{"project":{"name":"2"}},{}]}`)
	list, err := p.Projects(context.Background())
	if err != nil || len(list) != 1 || list[0] != (Project{"qits", "Qits", "7"}) {
		t.Fatal(list, err)
	}
	if rec.method != "GET" || rec.path != "/projects/api/projects" || rec.auth != "Bearer a-service-token" {
		t.Errorf("%+v", rec)
	}
	refused, _ := projectsServer(t, 503, "busy")
	broken, _ := projectsServer(t, 200, "[")
	for _, p := range []*ProjectsIssueDoors{{}, {BaseURL: closedURL(t)}, {BaseURL: "http://bad host"}, refused, broken} {
		if _, err := p.Projects(context.Background()); err == nil {
			t.Errorf("%+v: no error", p)
		}
	}
}

func TestProjectSlug(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000001"
	p, rec := projectsServer(t, 200, `{"project":{"slug":"qits","name":"Qits"}}`)
	if slug, err := p.ProjectSlug(context.Background(), id); err != nil || slug != "qits" {
		t.Fatal(slug, err)
	}
	if rec.method != "GET" || rec.path != "/projects/api/projects/"+id || rec.auth != "Bearer a-service-token" {
		t.Errorf("%+v", rec)
	}
	unknown, _ := projectsServer(t, 404, `{"message":"Project not found"}`)
	if slug, err := unknown.ProjectSlug(context.Background(), id); err != nil || slug != "" {
		t.Error(slug, err)
	}
	for _, answer := range []struct {
		status int
		body   string
	}{{403, ""}, {409, ""}, {503, "busy"}, {200, ""}, {200, "["}, {200, "{}"}, {200, "[]"}, {200, `{"slug":"qits"}`}, {200, `{"project":{"name":"qits"}}`}, {200, `{"project":{"slug":7}}`}} {
		p, _ := projectsServer(t, answer.status, answer.body)
		if slug, err := p.ProjectSlug(context.Background(), id); err == nil || slug != "" {
			t.Errorf("%+v: %q, no error", answer, slug)
		}
	}
	for _, p := range []*ProjectsIssueDoors{{}, {BaseURL: closedURL(t)}, {BaseURL: "http://bad host"}} {
		if _, err := p.ProjectSlug(context.Background(), id); err == nil {
			t.Errorf("%+v: no error", p)
		}
	}
}
