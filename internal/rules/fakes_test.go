package rules_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-observability-goservice/internal/peers"
)

// Go ports of the Java test helpers control/FakeRuleSource,
// control/FakeRuleIssueDesk (SuiteRuleIssueDesk is the same fake wired as a
// bean, so it needs no port of its own) and testdb/MetricRuleTables.

const (
	deploymentsPath = ".config/qits/deployments.yml"
	rulesPath       = ".config/qits/observability.yml"
)

// ruleSource is an in-memory DeclarationSource: files per version, and every read recorded.
type ruleSource struct {
	mu      sync.Mutex
	files   map[string]*peers.Blob
	reads   []string
	failure error
	// failOn, when set, fails only reads of this path.
	failOn string
}

func newRuleSource() *ruleSource { return &ruleSource{files: map[string]*peers.Blob{}} }

func (s *ruleSource) put(version, path, text string) *ruleSource {
	s.files[version+" "+path] = &peers.Blob{Text: text, CommitSHA: "sha-" + version}
	return s
}

func (s *ruleSource) deployments(version, text string) *ruleSource {
	return s.put(version, deploymentsPath, text)
}

func (s *ruleSource) rules(version, text string) *ruleSource { return s.put(version, rulesPath, text) }

func (s *ruleSource) Read(_ context.Context, _, repoName, version, path string) (*peers.Blob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = append(s.reads, repoName+"@"+version+" "+path)
	if s.failure != nil && (s.failOn == "" || s.failOn == path) {
		return nil, s.failure
	}
	return s.files[version+" "+path], nil
}

func (s *ruleSource) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.reads)
}

// openedIssue is what the desk filed.
type openedIssue struct {
	qualifiedID, projectID, title, description string
}

// issueDesk is an in-memory IssueDesk: every call recorded, issues numbered
// proj-1, proj-2…, and a failure, a gone issue or an already-resolved one
// armed per test.
type issueDesk struct {
	mu       sync.Mutex
	opened   []openedIssue
	comments []string
	resolved []string
	// failNext makes the next call of any kind fail, once.
	failNext error
	// failResolves makes every resolve fail while set.
	failResolves error
	// gone issues are unknown to qits-projects (404 on comment and resolve).
	gone map[string]bool
	// alreadyResolved issues were resolved by a person first (409 on resolve).
	alreadyResolved map[string]bool
	// onOpen runs after an issue is filed, outside the desk's lock.
	onOpen func(qualifiedID string)
	next   int
}

func newIssueDesk() *issueDesk {
	return &issueDesk{gone: map[string]bool{}, alreadyResolved: map[string]bool{}, next: 1}
}

func (d *issueDesk) maybeFail() error {
	if err := d.failNext; err != nil {
		d.failNext = nil
		return err
	}
	return nil
}

func (d *issueDesk) Open(_ context.Context, projectID, title, description string) (string, error) {
	d.mu.Lock()
	if err := d.maybeFail(); err != nil {
		d.mu.Unlock()
		return "", err
	}
	id := fmt.Sprintf("proj-%d", d.next)
	d.next++
	d.opened = append(d.opened, openedIssue{id, projectID, title, description})
	hook := d.onOpen
	d.mu.Unlock()
	if hook != nil {
		hook(id)
	}
	return id, nil
}

func (d *issueDesk) Comment(_ context.Context, qualifiedID, body string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.maybeFail(); err != nil {
		return false, err
	}
	if d.gone[qualifiedID] {
		return false, nil
	}
	d.comments = append(d.comments, qualifiedID+": "+body)
	return true, nil
}

func (d *issueDesk) Resolve(_ context.Context, qualifiedID, reason string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.maybeFail(); err != nil {
		return false, err
	}
	if d.failResolves != nil {
		return false, d.failResolves
	}
	if d.gone[qualifiedID] || d.alreadyResolved[qualifiedID] {
		return false, nil
	}
	d.resolved = append(d.resolved, qualifiedID+": "+reason)
	return true, nil
}

// eventLog records every published event; failing makes Publish fail.
type eventLog struct {
	mu      sync.Mutex
	names   []string
	events  []any
	failing bool
}

func (p *eventLog) Publish(_ context.Context, name string, payload any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failing {
		return errors.New("eventstream down")
	}
	p.names = append(p.names, name)
	p.events = append(p.events, payload)
	return nil
}

// countRows is MetricRuleTables.count: how many rows table holds.
func countRows(t *testing.T, pool *db.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", table, err)
	}
	return n
}
