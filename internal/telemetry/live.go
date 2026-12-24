package telemetry

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
)

// LiveFeed is the ONLY in-memory pub/sub state in qits-observability-goservice:
// it fans ingested spans, logs, and metrics out to active /observability/stream
// WebSocket subscribers without ever blocking or failing OTLP ingest.
type LiveFeed struct {
	queueSize       int
	dispatchBacklog int
	log             *slog.Logger

	mu          sync.RWMutex
	connections map[string]*liveConn

	dispatchCh      chan func()
	stopOnce        sync.Once
	stopCh          chan struct{}
	subscribeFrames atomic.Int64
}

type liveConn struct {
	id     string
	scope  Scope
	filter atomic.Pointer[Filter]
	// workspaces is filter's ForWorkspaces, for the records of workspaces.
	workspaces atomic.Pointer[Filter]

	mu      sync.Mutex
	closed  bool
	queue   []string
	dropped int64
	maxQ    int
	notify  chan struct{}
}

// NewLiveFeed starts a LiveFeed dispatcher with bounded backlog and per-connection queues.
func NewLiveFeed(queueSize, dispatchBacklog int, log *slog.Logger) *LiveFeed {
	if queueSize <= 0 {
		queueSize = 256
	}
	if dispatchBacklog <= 0 {
		dispatchBacklog = 1024
	}
	if log == nil {
		log = slog.Default()
	}
	lf := &LiveFeed{
		queueSize:       queueSize,
		dispatchBacklog: dispatchBacklog,
		log:             log,
		connections:     make(map[string]*liveConn),
		dispatchCh:      make(chan func(), dispatchBacklog),
		stopCh:          make(chan struct{}),
	}
	go lf.runDispatcher()
	return lf
}

// Close stops the dispatcher goroutine.
func (lf *LiveFeed) Close() {
	if lf == nil {
		return
	}
	lf.stopOnce.Do(func() {
		close(lf.stopCh)
	})
}

func (lf *LiveFeed) runDispatcher() {
	for {
		select {
		case <-lf.stopCh:
			return
		case fn := <-lf.dispatchCh:
			fn()
		}
	}
}

// SubscribeFrames returns how many subscribe frames have been processed (test seam).
func (lf *LiveFeed) SubscribeFrames() int64 {
	return lf.subscribeFrames.Load()
}

// PublishSpans fans spans out asynchronously to subscribed connections.
func (lf *LiveFeed) PublishSpans(spans []StoredSpan) {
	if lf == nil || len(spans) == 0 || !lf.anyoneListening() {
		return
	}
	copied := append([]StoredSpan(nil), spans...)
	select {
	case lf.dispatchCh <- func() { lf.dispatchSpans(copied) }:
	default:
		lf.countDroppedSpans(copied)
	}
}

// PublishLogs fans logs out asynchronously to subscribed connections.
func (lf *LiveFeed) PublishLogs(logs []StoredLog) {
	if lf == nil || len(logs) == 0 || !lf.anyoneListening() {
		return
	}
	copied := append([]StoredLog(nil), logs...)
	select {
	case lf.dispatchCh <- func() { lf.dispatchLogs(copied) }:
	default:
		lf.countDroppedLogs(copied)
	}
}

// PublishMetrics fans metric points out asynchronously to subscribed connections.
func (lf *LiveFeed) PublishMetrics(points []MetricPoint) {
	if lf == nil || len(points) == 0 || !lf.anyoneListening() {
		return
	}
	copied := append([]MetricPoint(nil), points...)
	select {
	case lf.dispatchCh <- func() { lf.dispatchMetrics(copied) }:
	default:
		lf.countDroppedMetrics(copied)
	}
}

func (lf *LiveFeed) anyoneListening() bool {
	lf.mu.RLock()
	defer lf.mu.RUnlock()
	for _, c := range lf.connections {
		if !c.getFilter().IsEmpty() {
			return true
		}
	}
	return false
}

func (lf *LiveFeed) snapshotConns() []*liveConn {
	lf.mu.RLock()
	defer lf.mu.RUnlock()
	out := make([]*liveConn, 0, len(lf.connections))
	for _, c := range lf.connections {
		out = append(out, c)
	}
	return out
}

func (lf *LiveFeed) dispatchSpans(spans []StoredSpan) {
	conns := lf.snapshotConns()
	for _, sp := range spans {
		src := SourceOf(sp.ResourceAttributes)
		var encoded string
		for _, c := range conns {
			if !c.filterFor(src).MatchesSpan(sp) {
				continue
			}
			if encoded == "" {
				frame, err := frameOf(FilterKindSpan, sp.ReceivedAtMillis, src.Key, SpanDtoOf(sp))
				if err != nil {
					break
				}
				b, err := json.Marshal(frame)
				if err != nil {
					break
				}
				encoded = string(b)
			}
			c.offer(encoded)
		}
	}
}

func (lf *LiveFeed) dispatchLogs(logs []StoredLog) {
	conns := lf.snapshotConns()
	for _, lg := range logs {
		src := SourceOf(lg.ResourceAttributes)
		var encoded string
		for _, c := range conns {
			if !c.filterFor(src).MatchesLog(lg) {
				continue
			}
			if encoded == "" {
				frame, err := frameOf(FilterKindLog, lg.ReceivedAtMillis, src.Key, LogDtoOf(lg))
				if err != nil {
					break
				}
				b, err := json.Marshal(frame)
				if err != nil {
					break
				}
				encoded = string(b)
			}
			c.offer(encoded)
		}
	}
}

func (lf *LiveFeed) dispatchMetrics(points []MetricPoint) {
	conns := lf.snapshotConns()
	for _, pt := range points {
		src := SourceOf(pt.ResourceAttributes)
		var encoded string
		for _, c := range conns {
			if !c.filterFor(src).MatchesMetric(pt) {
				continue
			}
			if encoded == "" {
				frame, err := frameOf(FilterKindMetric, pt.ReceivedAtMillis, src.Key, MetricDtoOf(pt))
				if err != nil {
					break
				}
				b, err := json.Marshal(frame)
				if err != nil {
					break
				}
				encoded = string(b)
			}
			c.offer(encoded)
		}
	}
}

func (lf *LiveFeed) countDroppedSpans(spans []StoredSpan) {
	for _, c := range lf.snapshotConns() {
		if c.getFilter().IsEmpty() {
			continue
		}
		var n int64
		for _, sp := range spans {
			if c.filterFor(SourceOf(sp.ResourceAttributes)).MatchesSpan(sp) {
				n++
			}
		}
		c.addDropped(n)
	}
}

func (lf *LiveFeed) countDroppedLogs(logs []StoredLog) {
	for _, c := range lf.snapshotConns() {
		if c.getFilter().IsEmpty() {
			continue
		}
		var n int64
		for _, lg := range logs {
			if c.filterFor(SourceOf(lg.ResourceAttributes)).MatchesLog(lg) {
				n++
			}
		}
		c.addDropped(n)
	}
}

func (lf *LiveFeed) countDroppedMetrics(points []MetricPoint) {
	for _, c := range lf.snapshotConns() {
		if c.getFilter().IsEmpty() {
			continue
		}
		var n int64
		for _, pt := range points {
			if c.filterFor(SourceOf(pt.ResourceAttributes)).MatchesMetric(pt) {
				n++
			}
		}
		c.addDropped(n)
	}
}

// ServeWS upgrades an HTTP connection to the /observability/stream WebSocket.
// scope is whose workspaces its reader sees.
func (lf *LiveFeed) ServeWS(w http.ResponseWriter, r *http.Request, scope Scope) {
	opts := &websocket.AcceptOptions{
		InsecureSkipVerify: true, // Origin/CORS checked by ingress middleware
	}
	// Echo qits.bearer subprotocol if the browser offered it (matching auth.Normalizer).
	if r.Header.Get("Sec-WebSocket-Protocol") != "" {
		opts.Subprotocols = []string{"qits.bearer"}
	}
	ws, err := websocket.Accept(w, r, opts)
	if err != nil {
		lf.log.Debug("websocket accept failed", "error", err)
		return
	}
	defer ws.CloseNow()

	conn := newLiveConn(uuid.NewString(), lf.queueSize, scope)
	lf.mu.Lock()
	lf.connections[conn.id] = conn
	lf.mu.Unlock()
	defer func() {
		lf.mu.Lock()
		delete(lf.connections, conn.id)
		lf.mu.Unlock()
		conn.close()
	}()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	// Writer goroutine + 30s keepalive pings.
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		pingTicker := time.NewTicker(30 * time.Second)
		defer pingTicker.Stop()
		for {
			if msg, ok := conn.pop(); ok {
				writeCtx, wCancel := context.WithTimeout(ctx, 10*time.Second)
				err := ws.Write(writeCtx, websocket.MessageText, []byte(msg))
				wCancel()
				if err != nil {
					cancel()
					return
				}
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-conn.notify:
			case <-pingTicker.C:
				pCtx, pCancel := context.WithTimeout(ctx, 5*time.Second)
				err := ws.Ping(pCtx)
				pCancel()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()

	// Reader loop for {"subscribe": [...]} frames.
	for {
		msgType, data, err := ws.Read(ctx)
		if err != nil {
			cancel()
			break
		}
		if msgType != websocket.MessageText {
			continue
		}
		lf.handleSubscribe(conn, data)
	}
	<-writerDone
}

func (lf *LiveFeed) handleSubscribe(conn *liveConn, data []byte) {
	defer lf.subscribeFrames.Add(1)
	filter, err := ParseSubscribeFrame(data)
	if err != nil {
		b, _ := json.Marshal(map[string]string{"error": err.Error()})
		conn.notice(string(b))
		return
	}
	conn.subscribe(filter)
}

func newLiveConn(id string, maxQ int, scope Scope) *liveConn {
	c := &liveConn{
		id:     id,
		scope:  scope,
		maxQ:   maxQ,
		notify: make(chan struct{}, 1),
	}
	c.subscribe(FilterNothing)
	return c
}

func (c *liveConn) subscribe(f *Filter) {
	c.workspaces.Store(f.ForWorkspaces())
	c.filter.Store(f)
}

// filterFor is the filter a record of src must match. What c may not see counts
// as unmatched, so that not even a dropped count tells of it.
func (c *liveConn) filterFor(src Source) *Filter {
	switch {
	case !IsWorkspaceSource(src.Key):
		return c.getFilter()
	case !c.scope.Sees(src):
		return FilterNothing
	}
	return c.workspaces.Load()
}

func (c *liveConn) getFilter() *Filter {
	f := c.filter.Load()
	if f == nil {
		return FilterNothing
	}
	return f
}

func (c *liveConn) signal() {
	select {
	case c.notify <- struct{}{}:
	default:
	}
}

func (c *liveConn) offer(frame string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if len(c.queue) >= c.maxQ {
		c.dropped++
		return
	}
	c.queue = append(c.queue, frame)
	c.signal()
}

func (c *liveConn) notice(frame string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.queue = append(c.queue, frame)
	c.signal()
}

func (c *liveConn) addDropped(n int64) {
	if n <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.dropped += n
	c.signal()
}

func (c *liveConn) pop() (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.queue) > 0 {
		msg := c.queue[0]
		c.queue = c.queue[1:]
		return msg, true
	}
	if c.dropped > 0 {
		n := c.dropped
		c.dropped = 0
		b, _ := json.Marshal(map[string]int64{"dropped": n})
		return string(b), true
	}
	return "", false
}

func (c *liveConn) close() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.signal()
}
