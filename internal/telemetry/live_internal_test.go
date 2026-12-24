package telemetry

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Ported from LiveConnectionTest: the per-connection queue holds at most maxQ frames, drops the
// rest, and says {"dropped": N} once when it drains. Plus the feed's dispatch, its overflow
// accounting and the WebSocket endpoint.

func drain(c *liveConn) []string {
	var out []string
	for {
		msg, ok := c.pop()
		if !ok {
			return out
		}
		out = append(out, msg)
	}
}

func everything(t *testing.T) *Filter {
	t.Helper()
	f, err := ParseSubscribeFrame([]byte(`{"subscribe":[{"conditions":[]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestLiveConnFramesGoOutInOrder(t *testing.T) {
	c := newLiveConn("c", 8, AllWorkspaces())
	c.offer("a")
	c.offer("b")
	c.offer("c")
	if got := drain(c); !reflect.DeepEqual(got, []string{"a", "b", "c"}) {
		t.Errorf("sent %v", got)
	}
	if _, ok := c.pop(); ok {
		t.Error("an idle connection has nothing to send")
	}
}

func TestLiveConnAFullQueueDropsAndSaysSoOnceWhenItDrains(t *testing.T) {
	c := newLiveConn("c", 3, AllWorkspaces())
	for i := 0; i < 10; i++ {
		c.offer("r" + string(rune('0'+i)))
	}
	if got := drain(c); !reflect.DeepEqual(got, []string{"r0", "r1", "r2", `{"dropped":7}`}) {
		t.Errorf("sent %v", got)
	}
	c.offer("after")
	if got := drain(c); !reflect.DeepEqual(got, []string{"after"}) {
		t.Errorf("the count starts again after the notice: %v", got)
	}
}

func TestLiveConnANoticeIsNeverDropped(t *testing.T) {
	c := newLiveConn("c", 1, AllWorkspaces())
	c.offer("r0")
	c.offer("r1")
	c.notice(`{"error":"x"}`)
	if got := drain(c); !reflect.DeepEqual(got, []string{"r0", `{"error":"x"}`, `{"dropped":1}`}) {
		t.Errorf("sent %v", got)
	}
}

func TestLiveConnRecordsTheDispatcherLostAreReportedOnAnIdleConnection(t *testing.T) {
	c := newLiveConn("c", 4, AllWorkspaces())
	c.addDropped(0)
	if got := drain(c); got != nil {
		t.Errorf("nothing lost, nothing said: %v", got)
	}
	c.addDropped(12)
	select {
	case <-c.notify:
	default:
		t.Error("a drop must wake the writer")
	}
	if got := drain(c); !reflect.DeepEqual(got, []string{`{"dropped":12}`}) {
		t.Errorf("sent %v", got)
	}
}

func TestLiveConnAClosedConnectionTakesNothingMore(t *testing.T) {
	c := newLiveConn("c", 4, AllWorkspaces())
	c.offer("r0")
	c.close()
	c.offer("r1")
	c.notice(`{"error":"x"}`)
	c.addDropped(3)
	if got := drain(c); !reflect.DeepEqual(got, []string{"r0"}) {
		t.Errorf("sent %v", got)
	}
}

func TestLiveConnFilterDefaultsToNothing(t *testing.T) {
	c := newLiveConn("c", 1, AllWorkspaces())
	if c.getFilter() != FilterNothing {
		t.Error("a new connection subscribes to nothing")
	}
	c.subscribe(nil)
	if c.getFilter() != FilterNothing {
		t.Error("a cleared filter reads as nothing")
	}
}

func TestNewLiveFeedDefaultsAndClose(t *testing.T) {
	lf := NewLiveFeed(0, -1, nil)
	if lf.queueSize != 256 || lf.dispatchBacklog != 1024 || lf.log == nil {
		t.Errorf("defaults: %d %d", lf.queueSize, lf.dispatchBacklog)
	}
	lf.Close()
	lf.Close() // idempotent
	var nilFeed *LiveFeed
	nilFeed.Close()
	nilFeed.PublishSpans([]StoredSpan{{}})
	nilFeed.PublishLogs([]StoredLog{{}})
	nilFeed.PublishMetrics([]MetricPoint{{}})
}

func addConn(lf *LiveFeed, id string, f *Filter, maxQ int) *liveConn {
	c := newLiveConn(id, maxQ, AllWorkspaces())
	c.subscribe(f)
	lf.mu.Lock()
	lf.connections[id] = c
	lf.mu.Unlock()
	return c
}

func waitFrames(t *testing.T, c *liveConn, n int) []string {
	t.Helper()
	var got []string
	deadline := time.Now().Add(5 * time.Second)
	for len(got) < n && time.Now().Before(deadline) {
		if msg, ok := c.pop(); ok {
			got = append(got, msg)
			continue
		}
		select {
		case <-c.notify:
		case <-time.After(10 * time.Millisecond):
		}
	}
	if len(got) < n {
		t.Fatalf("got %d frames %v, want %d", len(got), got, n)
	}
	return got
}

func TestLiveFeedPublishesNothingWhenNobodyListens(t *testing.T) {
	lf := NewLiveFeed(4, 4, nil)
	defer lf.Close()
	idle := addConn(lf, "idle", FilterNothing, 4)
	lf.PublishSpans([]StoredSpan{{Name: "s"}})
	lf.PublishLogs([]StoredLog{{Body: "b"}})
	lf.PublishMetrics([]MetricPoint{{Name: "m"}})
	lf.PublishLogs(nil)
	if len(lf.dispatchCh) != 0 {
		t.Error("nothing may be queued for dispatch without a subscriber")
	}
	if _, ok := idle.pop(); ok {
		t.Error("an unsubscribed connection received a frame")
	}
}

func TestLiveFeedDispatchesMatchingRecordsAsFrames(t *testing.T) {
	lf := NewLiveFeed(16, 16, nil)
	defer lf.Close()
	all := addConn(lf, "all", everything(t), 16)
	logsOnly, _ := ParseSubscribeFrame([]byte(`{"subscribe":[{"conditions":[{"field":"kind","op":"exact","value":"log"}]}]}`))
	onlyLogs := addConn(lf, "logs", logsOnly, 16)

	res := map[string]string{"service.name": "svc"}
	lf.PublishSpans([]StoredSpan{{TraceID: "t", Name: "GET /", ResourceAttributes: res, ReceivedAtMillis: 7}})
	lf.PublishLogs([]StoredLog{{Body: "hello", ResourceAttributes: res, ReceivedAtMillis: 8}})
	lf.PublishMetrics([]MetricPoint{{Name: "m", Value: 1, ResourceAttributes: res, ReceivedAtMillis: 9}})
	// A metric whose value cannot be encoded is skipped, not sent half-written.
	lf.PublishMetrics([]MetricPoint{{Name: "nan", Value: math.NaN(), ResourceAttributes: res}})
	lf.PublishLogs([]StoredLog{{Body: "last", ResourceAttributes: res, ReceivedAtMillis: 10}})

	got := waitFrames(t, all, 4)
	type frame struct {
		Kind             string         `json:"kind"`
		ReceivedAtMillis int64          `json:"receivedAtMillis"`
		Source           string         `json:"source"`
		Record           map[string]any `json:"record"`
	}
	var kinds []string
	for _, raw := range got {
		var f frame
		if err := json.Unmarshal([]byte(raw), &f); err != nil {
			t.Fatalf("frame %s: %v", raw, err)
		}
		if f.Source != "_service/svc" {
			t.Errorf("source = %q", f.Source)
		}
		kinds = append(kinds, f.Kind)
	}
	if !reflect.DeepEqual(kinds, []string{"span", "log", "metric", "log"}) {
		t.Errorf("kinds = %v", kinds)
	}
	logFrames := waitFrames(t, onlyLogs, 2)
	if !strings.Contains(logFrames[0], `"body":"hello"`) || !strings.Contains(logFrames[1], `"body":"last"`) {
		t.Errorf("log frames = %v", logFrames)
	}
	if extra := drain(all); len(extra) != 0 {
		t.Errorf("unexpected frames %v", extra)
	}
}

// An overloaded dispatcher drops whole batches; each subscriber is told how many of its records went.
func TestLiveFeedCountsWhatAFullDispatcherDropped(t *testing.T) {
	lf := &LiveFeed{
		queueSize:   4,
		log:         slog.Default(),
		connections: map[string]*liveConn{},
		dispatchCh:  make(chan func()), // no dispatcher running: every send hits default
		stopCh:      make(chan struct{}),
	}
	spansOnly, _ := ParseSubscribeFrame([]byte(`{"subscribe":[{"conditions":[{"field":"kind","op":"exact","value":"span"}]}]}`))
	all := addConn(lf, "all", everything(t), 4)
	spans := addConn(lf, "spans", spansOnly, 4)
	idle := addConn(lf, "idle", FilterNothing, 4)

	lf.PublishSpans([]StoredSpan{{Name: "a"}, {Name: "b"}})
	lf.PublishLogs([]StoredLog{{Body: "a"}, {Body: "b"}, {Body: "c"}})
	lf.PublishMetrics([]MetricPoint{{Name: "m"}})

	if got := drain(all); !reflect.DeepEqual(got, []string{`{"dropped":6}`}) {
		t.Errorf("all: %v", got)
	}
	if got := drain(spans); !reflect.DeepEqual(got, []string{`{"dropped":2}`}) {
		t.Errorf("spans: %v", got)
	}
	if got := drain(idle); got != nil {
		t.Errorf("idle: %v", got)
	}
}

func TestLiveFeedHandleSubscribe(t *testing.T) {
	lf := NewLiveFeed(4, 4, nil)
	defer lf.Close()
	c := newLiveConn("c", 4, AllWorkspaces())
	lf.handleSubscribe(c, []byte(`{"subscribe":[{"conditions":[]}]}`))
	if c.getFilter().IsEmpty() {
		t.Error("the subscription was not applied")
	}
	lf.handleSubscribe(c, []byte(`[]`))
	if got := drain(c); len(got) != 1 || !strings.Contains(got[0], `"error":"a frame must be a JSON object`) {
		t.Errorf("error notice = %v", got)
	}
	if c.getFilter().IsEmpty() {
		t.Error("a refused frame must keep the previous subscription")
	}
	if lf.SubscribeFrames() != 2 {
		t.Errorf("subscribe frames = %d", lf.SubscribeFrames())
	}
}

func TestLiveFeedServeWS(t *testing.T) {
	lf := NewLiveFeed(16, 16, nil)
	defer lf.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { lf.ServeWS(w, r, AllWorkspaces()) }))
	defer srv.Close()

	// A plain HTTP request is refused by the upgrade and leaves no connection behind.
	resp, err := http.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusSwitchingProtocols {
		t.Fatal("a plain GET was upgraded")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), &websocket.DialOptions{
		Subprotocols: []string{"qits.bearer", "token"},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer ws.CloseNow()
	if ws.Subprotocol() != "qits.bearer" {
		t.Errorf("subprotocol = %q, want the qits.bearer echo", ws.Subprotocol())
	}

	// A binary frame is ignored; only text frames subscribe.
	if err := ws.Write(ctx, websocket.MessageBinary, []byte(`{"subscribe":[{"conditions":[]}]}`)); err != nil {
		t.Fatal(err)
	}
	if err := ws.Write(ctx, websocket.MessageText, []byte(`{"subscribe":[{"conditions":[{"field":"kind","op":"exact","value":"log"}]}]}`)); err != nil {
		t.Fatal(err)
	}
	for lf.SubscribeFrames() < 1 {
		if ctx.Err() != nil {
			t.Fatal("subscribe frame never processed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if lf.SubscribeFrames() != 1 {
		t.Errorf("subscribe frames = %d: the binary frame must not count", lf.SubscribeFrames())
	}

	lf.PublishSpans([]StoredSpan{{Name: "not for me"}})
	lf.PublishLogs([]StoredLog{{Body: "for me", ResourceAttributes: map[string]string{"service.name": "svc"}}})
	_, msg, err := ws.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !strings.Contains(string(msg), `"kind":"log"`) || !strings.Contains(string(msg), `"body":"for me"`) {
		t.Errorf("frame = %s", msg)
	}

	if err := ws.Write(ctx, websocket.MessageText, []byte(`nope`)); err != nil {
		t.Fatal(err)
	}
	_, msg, err = ws.Read(ctx)
	if err != nil || !strings.Contains(string(msg), `"error":"not JSON`) {
		t.Errorf("error frame = %s (%v)", msg, err)
	}

	_ = ws.Close(websocket.StatusNormalClosure, "")
	for {
		lf.mu.RLock()
		n := len(lf.connections)
		lf.mu.RUnlock()
		if n == 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("the closed connection was never unregistered")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestLiveFeedKeepsAWorkspaceFromWhoMayNotSeeIt(t *testing.T) {
	const projectA, projectB = "00000000-0000-4000-8000-0000000000a1", "00000000-0000-4000-8000-0000000000b2"
	inProject := func(id string) Scope { return WorkspacesIn(func(p string) bool { return p == id }) }
	byWorkspace := `{"field":"resource","key":"qits.workspace.id","op":"exact","value":"ws-1"}`
	subscribers := []struct {
		name, groups string
		scope        Scope
		sees         bool
	}{
		{"own project, by the workspace", byWorkspace, inProject(projectA), true},
		{"unbound, by the workspace", byWorkspace, AllWorkspaces(), true},
		{"unbound, everything", ``, AllWorkspaces(), false},
		{"own project, everything", ``, inProject(projectA), false},
		{"other project, by the workspace", byWorkspace, inProject(projectB), false},
		{"nobody, by the workspace", byWorkspace, NoWorkspaces(), false},
	}
	res := map[string]string{"service.name": "svc", ProjectIDAttribute: projectA, ProjectAttribute: "proj",
		RepositoryNameAttribute: "repo", WorkspaceAttribute: "ws-1"}
	publish := func(lf *LiveFeed) {
		lf.PublishSpans([]StoredSpan{{Name: "s", ResourceAttributes: res}})
		lf.PublishLogs([]StoredLog{{Body: "l", ResourceAttributes: res}})
		lf.PublishMetrics([]MetricPoint{{Name: "m", ResourceAttributes: res}})
	}
	connect := func(lf *LiveFeed) []*liveConn {
		conns := make([]*liveConn, len(subscribers))
		for i, s := range subscribers {
			f, err := ParseSubscribeFrame([]byte(`{"subscribe":[{"conditions":[` + s.groups + `]}]}`))
			if err != nil {
				t.Fatal(err)
			}
			conns[i] = newLiveConn(s.name, 16, s.scope)
			conns[i].subscribe(f)
			lf.connections[s.name] = conns[i]
		}
		return conns
	}

	lf := NewLiveFeed(16, 16, nil)
	defer lf.Close()
	conns := connect(lf)
	last := addConn(lf, "last", everything(t), 16)
	publish(lf)
	lf.PublishLogs([]StoredLog{{Body: "end", ResourceAttributes: map[string]string{"service.name": "svc"}}})
	waitFrames(t, last, 1)
	overloaded := &LiveFeed{queueSize: 4, log: slog.Default(), connections: map[string]*liveConn{},
		dispatchCh: make(chan func()), stopCh: make(chan struct{})}
	dropping := connect(overloaded)
	publish(overloaded)

	for i, s := range subscribers {
		frames := drain(conns[i])
		if named := strings.Contains(strings.Join(frames, "\n"), "ws-1"); named != s.sees || s.sees && len(frames) != 3 {
			t.Errorf("%s: %v", s.name, frames)
		}
		if got := strings.Join(drain(dropping[i]), "\n"); (got != "") != s.sees {
			t.Errorf("%s: the dropped count says %q", s.name, got)
		}
	}
}
