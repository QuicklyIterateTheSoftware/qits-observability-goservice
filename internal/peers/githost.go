// Package peers holds outbound HTTP clients for qits-githost-goservice and
// qits-projects-goservice used by metric rules (qits-3215).
package peers

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"qits.wohlben.eu/qits-integrations-golib/httpx"
)

// CommitSHAHeader is returned by qits-githost-goservice on blob reads.
const CommitSHAHeader = "Git-Commit-Sha"

// Blob is a file read from qits-githost-goservice.
type Blob struct {
	Text      string
	CommitSHA string
}

// ReadError is returned when qits-githost-goservice fails to answer.
type ReadError struct {
	Msg       string
	Retryable bool
}

func (e *ReadError) Error() string { return e.Msg }

// GitHostBlobs reads .config/qits/{deployments,observability}.yml from qits-githost-goservice.
type GitHostBlobs struct {
	BaseURL string
	Client  *http.Client
}

// NewGitHostBlobs builds the reader with a client that sends the service's
// bearer to baseURL's origin. httpx.NewClient alone sends it only to https
// hosts under qits.<domain>, so a configured wire alias such as
// http://dev-qits-githost-goservice:8080 got no bearer and every read
// answered 401 (qits-4266). The base URL is the operator's setting and names
// the platform's githost, so its origin may get the bearer.
func NewGitHostBlobs(baseURL string, tokens httpx.TokenSource, timeout time.Duration) *GitHostBlobs {
	t := &httpx.Transport{Tokens: tokens}
	if u, err := url.Parse(strings.TrimSpace(baseURL)); err == nil && u.Scheme != "" && u.Host != "" {
		t.AllowedHosts = []string{u.Scheme + "://" + u.Host}
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return &GitHostBlobs{BaseURL: baseURL, Client: &http.Client{Transport: t, Timeout: timeout}}
}

// Read fetches path at refs/tags/<version>. Returns (nil, nil) on 404.
func (g *GitHostBlobs) Read(ctx context.Context, projectID, repoName, version, path string) (*Blob, error) {
	return g.ReadAt(ctx, projectID, repoName, "refs/tags/"+version, path)
}

// ReadAt fetches path at rev (branch, tag ref, or sha). Returns (nil, nil) on 404.
func (g *GitHostBlobs) ReadAt(ctx context.Context, projectID, repoName, rev, path string) (*Blob, error) {
	base := strings.TrimRight(strings.TrimSpace(g.BaseURL), "/")
	if base == "" {
		return nil, &ReadError{Msg: "githost URL is not configured", Retryable: true}
	}
	encodedRev := strings.ReplaceAll(rev, "/", "%2F")
	target := base + "/git/" + projectID + "/" + repoName + "/blob/" + encodedRev + "/" + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, &ReadError{Msg: fmt.Sprintf("build githost request %s: %v", target, err), Retryable: false}
	}
	client := g.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, &ReadError{Msg: fmt.Sprintf("could not read %s: %v", target, err), Retryable: true}
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		st := resp.StatusCode
		retry := st >= 500 || st == 401 || st == 403 || st == 408 || st == 429
		return nil, &ReadError{Msg: fmt.Sprintf("could not read %s: git host answered %d", target, st), Retryable: retry}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, &ReadError{Msg: fmt.Sprintf("reading body of %s: %v", target, err), Retryable: true}
	}
	return &Blob{
		Text:      string(body),
		CommitSHA: strings.TrimSpace(resp.Header.Get(CommitSHAHeader)),
	}, nil
}
