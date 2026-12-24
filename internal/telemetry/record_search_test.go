package telemetry_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"qits.wohlben.eu/qits-observability-goservice/internal/apigen"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

// Ported from TelemetryRecordSearchTest: the window, the newest-kept truncation, the metric-point
// rule, and parity with the live feed — one record and one filter give the same verdict and the
// same frame on both.

var (
	rsCI  = map[string]string{"service.name": "qits-ci", "service.version": "2026.912.101500"}
	rsIDP = map[string]string{"service.name": "qits-idp"}
)

func rsLog(at time.Time, severity int32, body string, res map[string]string) telemetry.StoredLog {
	text := "INFO"
	if severity >= 17 {
		text = "ERROR"
	}
	return telemetry.StoredLog{
		EpochNanos: at.UnixNano(), SeverityNumber: severity, SeverityText: text, Body: body,
		ServiceName: res["service.name"], Attributes: map[string]string{}, ResourceAttributes: res,
		ReceivedAtMillis: at.UnixMilli() + 5_000,
	}
}

func rsSpan(start time.Time, name string, res map[string]string) telemetry.StoredSpan {
	return telemetry.StoredSpan{
		TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", SpanID: "00f067aa0ba902b7", ServiceName: res["service.name"],
		ScopeName: "scope", Name: name, Kind: "SERVER", StartEpochNanos: start.UnixNano(),
		EndEpochNanos: start.Add(30 * time.Second).UnixNano(), Status: "ERROR", StatusMessage: "boom",
		Attributes:         map[string]string{},
		Events:             []telemetry.SpanEvent{telemetry.NewSpanEvent("exception", start.UnixNano(), map[string]string{})},
		ResourceAttributes: res, ReceivedAtMillis: start.Add(60 * time.Second).UnixMilli(),
	}
}

func rsMetric(at time.Time, value float64) telemetry.MetricPoint {
	return telemetry.MetricPoint{
		Name: "jvm.memory.used", Unit: "By", Type: "GAUGE", Value: value, EpochNanos: at.UnixNano(),
		Attributes: map[string]string{"pool": "heap"}, ServiceName: "qits-ci", ResourceAttributes: rsCI,
		ReceivedAtMillis: at.UnixMilli(),
	}
}

func rsFilter(t testing.TB, groups string) *telemetry.Filter {
	t.Helper()
	f, err := telemetry.ParseFilterGroups(json.RawMessage(groups))
	if err != nil {
		t.Fatalf("filter %s: %v", groups, err)
	}
	return f
}

// recordOf is the record of a frame, as T.
func recordOf[T any](frame telemetry.TelemetryStreamFrame) T {
	var out T
	if err := json.Unmarshal(frame.Record, &out); err != nil {
		panic(err)
	}
	return out
}

const rsEverything = `[{"conditions":[]}]`

func rsSearch(t *testing.T, f *queryFixture, filter *telemetry.Filter, source string, since *time.Time, until time.Time, limit int) apigen.SearchTelemetryRecordsResponse {
	t.Helper()
	res, err := f.query.SearchRecords(context.Background(), telemetry.AllWorkspaces(), filter, source, since, until, limit)
	if err != nil {
		t.Fatalf("SearchRecords: %v", err)
	}
	return res
}

func rsBodies(r apigen.SearchTelemetryRecordsResponse) []string {
	out := []string{}
	for _, fr := range r.Records {
		out = append(out, recordOf[telemetry.TelemetryLogDto](fr).Body)
	}
	return out
}

func at(d time.Duration) *time.Time { t := qT0.Add(d); return &t }

func TestRecordSearchWindowAndTruncation(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	everything := rsFilter(t, rsEverything)
	since, until := qT0, qT0.Add(60*time.Second)

	t.Run("both edges of the window are inclusive to the nanosecond", func(t *testing.T) {
		g := newQueryFixture(t, telemetry.RingConfig{})
		g.logs(t,
			rsLog(since.Add(-time.Nanosecond), 9, "just before", rsCI),
			rsLog(since, 9, "at since", rsCI),
			rsLog(qT0.Add(30*time.Second), 9, "inside", rsCI),
			rsLog(until, 9, "at until", rsCI),
			rsLog(until.Add(time.Nanosecond), 9, "just after", rsCI),
		)
		r := rsSearch(t, g, everything, "", &since, until, 100)
		if got := rsBodies(r); !reflect.DeepEqual(got, []string{"at since", "inside", "at until"}) || r.Truncated {
			t.Errorf("window = %v truncated=%v", got, r.Truncated)
		}
	})

	t.Run("a span is in the window by its start and not by when it arrived", func(t *testing.T) {
		g := newQueryFixture(t, telemetry.RingConfig{})
		g.spans(t, rsSpan(qT0.Add(50*time.Second), "starts inside", rsCI), rsSpan(qT0.Add(-40*time.Second), "starts before", rsCI))
		r := rsSearch(t, g, everything, "", &since, until, 100)
		if len(r.Records) != 1 || recordOf[telemetry.TelemetrySpanDto](r.Records[0]).Name != "starts inside" || r.Records[0].Kind != "span" {
			t.Errorf("records = %+v", r.Records)
		}
	})

	t.Run("no since reaches back to the start of the buffer", func(t *testing.T) {
		g := newQueryFixture(t, telemetry.RingConfig{})
		g.logs(t, rsLog(time.Unix(1, 0), 9, "ancient", rsCI))
		if got := rsBodies(rsSearch(t, g, everything, "", nil, qT0, 100)); !reflect.DeepEqual(got, []string{"ancient"}) {
			t.Errorf("records = %v", got)
		}
	})

	t.Run("a record without a timestamp is placed by its arrival", func(t *testing.T) {
		g := newQueryFixture(t, telemetry.RingConfig{})
		lg := rsLog(qT0, 9, "undated", rsCI)
		lg.EpochNanos = 0
		lg.ReceivedAtMillis = qT0.Add(10 * time.Second).UnixMilli()
		g.logs(t, lg)
		if got := rsBodies(rsSearch(t, g, everything, "", &since, until, 100)); !reflect.DeepEqual(got, []string{"undated"}) {
			t.Errorf("records = %v", got)
		}
	})

	t.Run("truncation keeps the newest and returns them oldest first", func(t *testing.T) {
		var logs []telemetry.StoredLog
		for i := 9; i >= 0; i-- { // arrival order is not time order
			logs = append(logs, rsLog(qT0.Add(time.Duration(i)*time.Second), 9, "r"+string(rune('0'+i)), rsCI))
		}
		f.logs(t, logs...)
		r := rsSearch(t, f, everything, "", &since, until, 3)
		if got := rsBodies(r); !reflect.DeepEqual(got, []string{"r7", "r8", "r9"}) || !r.Truncated {
			t.Errorf("records = %v truncated=%v", got, r.Truncated)
		}
		if r := rsSearch(t, f, everything, "", &since, until, 10); r.Truncated || len(r.Records) != 10 {
			t.Errorf("exactly limit matches is not truncated: %d %v", len(r.Records), r.Truncated)
		}
	})

	t.Run("instants beyond the nanosecond range clamp", func(t *testing.T) {
		farPast := time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC)
		farFuture := time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC)
		if r := rsSearch(t, f, everything, "", &farPast, farFuture, 100); len(r.Records) != 10 {
			t.Errorf("a window over all time finds everything: %d", len(r.Records))
		}
	})
}

func TestRecordSearchMetricsSourcesAndBufferedSince(t *testing.T) {
	everything := rsFilter(t, rsEverything)

	t.Run("a metric is found only by its latest point", func(t *testing.T) {
		g := newQueryFixture(t, telemetry.RingConfig{})
		g.metrics(t, rsMetric(qT0.Add(10*time.Second), 1))
		if r := rsSearch(t, g, everything, "", at(0), qT0.Add(60*time.Second), 100); len(r.Records) != 1 || r.Records[0].Kind != "metric" {
			t.Errorf("records = %+v", r.Records)
		}
		g.metrics(t, rsMetric(qT0.Add(120*time.Second), 2))
		if r := rsSearch(t, g, everything, "", at(0), qT0.Add(60*time.Second), 100); len(r.Records) != 0 {
			t.Errorf("the replaced point left the window: %+v", r.Records)
		}
		if r := rsSearch(t, g, everything, "", at(0), qT0.Add(180*time.Second), 100); len(r.Records) != 1 {
			t.Errorf("records = %+v", r.Records)
		}
	})

	t.Run("a metric past its declared TTL is not found", func(t *testing.T) {
		g := newQueryFixture(t, telemetry.RingConfig{})
		m := rsMetric(qT0, 1)
		m.Metadata = map[string]string{telemetry.SeriesTTLKey: "1m"}
		m.ReceivedAtMillis = g.clk.now.UnixMilli()
		g.metrics(t, m)
		if r := rsSearch(t, g, everything, "", nil, qT0.Add(time.Hour), 100); len(r.Records) != 1 {
			t.Fatalf("fresh series: %+v", r.Records)
		}
		g.clk.advance(2 * time.Minute)
		if r := rsSearch(t, g, everything, "", nil, qT0.Add(time.Hour), 100); len(r.Records) != 0 {
			t.Errorf("expired series still found: %+v", r.Records)
		}
	})

	t.Run("a source narrows the search and bufferedSince to that bucket", func(t *testing.T) {
		g := newQueryFixture(t, telemetry.RingConfig{})
		if r := rsSearch(t, g, everything, "", at(0), qT0.Add(60*time.Second), 100); r.BufferedSince != nil || r.Records == nil {
			t.Errorf("an empty buffer has no bufferedSince: %+v", r)
		}
		g.logs(t, rsLog(qT0, 9, "from ci", rsCI))
		g.logs(t, rsLog(qT0.Add(time.Second), 9, "from idp", rsIDP))
		idp := rsSearch(t, g, everything, "_service/qits-idp", at(0), qT0.Add(60*time.Second), 100)
		all := rsSearch(t, g, everything, "", at(0), qT0.Add(60*time.Second), 100)
		if got := rsBodies(idp); !reflect.DeepEqual(got, []string{"from idp"}) || idp.Records[0].Source != "_service/qits-idp" {
			t.Errorf("idp = %v", got)
		}
		if want := time.UnixMilli(qT0.Add(time.Second).UnixMilli() + 5_000).UTC(); !idp.BufferedSince.Equal(want) {
			t.Errorf("idp bufferedSince = %v, want %v", idp.BufferedSince, want)
		}
		if got := rsBodies(all); !reflect.DeepEqual(got, []string{"from ci", "from idp"}) {
			t.Errorf("all = %v", got)
		}
		if want := time.UnixMilli(qT0.UnixMilli() + 5_000).UTC(); !all.BufferedSince.Equal(want) {
			t.Errorf("all bufferedSince = %v, want %v", all.BufferedSince, want)
		}
		if r := rsSearch(t, g, rsFilter(t, `[]`), "", at(0), qT0.Add(60*time.Second), 100); len(r.Records) != 0 {
			t.Errorf("an empty group list matches nothing, as it does live: %+v", r.Records)
		}
	})
}

func TestRecordSearchGivesTheSameVerdictAndFrameAsTheLiveFeed(t *testing.T) {
	f := newQueryFixture(t, telemetry.RingConfig{})
	feed := telemetry.NewLiveFeed(256, 256, nil)
	defer feed.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		feed.ServeWS(w, r, telemetry.AllWorkspaces())
	}))
	defer srv.Close()

	logs := []telemetry.StoredLog{
		rsLog(qT0, 17, "Connection refused by qits-githost", rsCI),
		rsLog(qT0.Add(time.Second), 9, "started in 3s", rsCI),
		rsLog(qT0.Add(2*time.Second), 17, "token rejected", rsIDP),
	}
	spans := []telemetry.StoredSpan{rsSpan(qT0.Add(3*time.Second), "GET /ci/api/runs", rsCI), rsSpan(qT0.Add(4*time.Second), "GET /idp", rsIDP)}
	metrics := []telemetry.MetricPoint{rsMetric(qT0.Add(5*time.Second), 1)}
	f.logs(t, logs...)
	f.spans(t, spans...)
	f.metrics(t, metrics...)

	filters := []string{
		`[{"conditions":[]}]`,
		`[{"conditions":[{"field":"severity","op":"min","value":"ERROR"}]}]`,
		`[{"conditions":[{"field":"service","op":"exact","value":"qits-ci"},{"field":"kind","op":"exact","value":"span"}]}]`,
		`[{"conditions":[{"field":"body","op":"contains","value":"REFUSED"}]},{"conditions":[{"field":"kind","op":"exact","value":"metric"}]}]`,
		`[{"conditions":[{"field":"resource","key":"service.version","op":"prefix","value":"2026.912"}]}]`,
		`[{"conditions":[{"field":"event","op":"exists","value":false}]}]`,
	}
	for n, groups := range filters {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			cancel()
			t.Fatalf("dial: %v", err)
		}
		// The filter under test, ORed with a sentinel group no stored record matches.
		sentinel := "sentinel-" + string(rune('0'+n))
		sub := `{"subscribe":` + strings.TrimSuffix(groups, "]") + `,{"conditions":[{"field":"body","op":"exact","value":"` + sentinel + `"}]}]}`
		before := feed.SubscribeFrames()
		if err := ws.Write(ctx, websocket.MessageText, []byte(sub)); err != nil {
			t.Fatal(err)
		}
		for feed.SubscribeFrames() == before && ctx.Err() == nil {
			time.Sleep(2 * time.Millisecond)
		}

		feed.PublishLogs(logs)
		feed.PublishSpans(spans)
		feed.PublishMetrics(metrics)
		// One dispatcher, FIFO: once the sentinel is through, every batch above is too.
		feed.PublishLogs([]telemetry.StoredLog{rsLog(qT0, 9, sentinel, map[string]string{})})
		var live []string
		for {
			_, msg, err := ws.Read(ctx)
			if err != nil {
				t.Fatalf("%s: read: %v", groups, err)
			}
			if strings.Contains(string(msg), sentinel) {
				break
			}
			live = append(live, string(msg))
		}
		_ = ws.Close(websocket.StatusNormalClosure, "")
		cancel()

		var searched []string
		for _, fr := range rsSearch(t, f, rsFilter(t, groups), "", at(0), qT0.Add(60*time.Second), 100).Records {
			b, _ := json.Marshal(fr)
			searched = append(searched, string(b))
		}
		sort.Strings(live)
		sort.Strings(searched)
		if len(live) == 0 {
			t.Errorf("the filter matched nothing: %s", groups)
		}
		if !reflect.DeepEqual(live, searched) {
			t.Errorf("%s:\nlive     %v\nsearched %v", groups, live, searched)
		}
	}
}
