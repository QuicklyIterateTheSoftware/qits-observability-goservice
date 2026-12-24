package telemetry_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"qits.wohlben.eu/qits-integrations-golib/db"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

const declSource = "_service/svc-d"

// clock is a settable test clock.
type clock struct{ now time.Time }

func (c *clock) Now() time.Time          { return c.now }
func (c *clock) advance(d time.Duration) { c.now = c.now.Add(d) }

type declFixture struct {
	pool  *db.Pool
	clk   *clock
	ring  *telemetry.RingStore
	query *telemetry.QueryService
	logs  *bytes.Buffer
}

func newDeclFixture(t *testing.T, sharedCap int) *declFixture {
	t.Helper()
	f := &declFixture{
		pool: testkit.OpenDB(t),
		clk:  &clock{now: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)},
		logs: &bytes.Buffer{},
	}
	f.restart(sharedCap)
	return f
}

// restart builds a new ring on the same database, as a service restart does.
func (f *declFixture) restart(sharedCap int) {
	f.ring = telemetry.NewRingStore(f.pool, telemetry.RingConfig{
		MaxMetricSeries: sharedCap,
		Now:             f.clk.Now,
		Log:             slog.New(slog.NewTextHandler(f.logs, nil)),
	})
	f.query = &telemetry.QueryService{Ring: f.ring, Now: f.clk.Now}
}

func (f *declFixture) point(name, series string, metadata map[string]string) telemetry.MetricPoint {
	p := makeGaugeMetric("svc-d", name, series, 1, f.clk.now.UnixMilli())
	p.Metadata = metadata
	return p
}

func (f *declFixture) add(t *testing.T, pts ...telemetry.MetricPoint) {
	t.Helper()
	if err := f.ring.AddMetrics(context.Background(), pts); err != nil {
		t.Fatalf("AddMetrics: %v", err)
	}
}

// series returns the "series" attribute of each latest-value item of metric name.
func (f *declFixture) series(t *testing.T, name string) []string {
	t.Helper()
	metrics, err := f.query.MetricsIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: declSource}, name, "")
	if err != nil {
		t.Fatalf("MetricsIn: %v", err)
	}
	out := []string{}
	for _, m := range metrics {
		out = append(out, m.Attributes["series"])
	}
	return out
}

func (f *declFixture) declared(t *testing.T) []telemetry.TelemetryDeclaredMetricDto {
	t.Helper()
	st, err := f.query.StoreState(context.Background(), telemetry.AllWorkspaces())
	if err != nil {
		t.Fatalf("StoreState: %v", err)
	}
	return st.DeclaredMetrics
}

func limitOf(n string) map[string]string { return map[string]string{telemetry.SeriesLimitKey: n} }

func TestDeclaredLimitIsSeparateFromTheSharedCap(t *testing.T) {
	f := newDeclFixture(t, 2)
	f.add(t,
		f.point("cpu", "a", nil),
		f.point("cpu", "b", nil),
		f.point("table.size", "t1", limitOf("3")),
		f.point("table.size", "t2", limitOf("3")),
		f.point("table.size", "t3", limitOf("3")),
		f.point("table.size", "t4", limitOf("3")), // over its own limit
		f.point("cpu", "c", nil),                  // over the shared cap
	)
	if got := f.series(t, "cpu"); strings.Join(got, ",") != "a,b" {
		t.Fatalf("cpu series = %v, want a,b: the declared metric must not use the shared cap", got)
	}
	if got := f.series(t, "table.size"); strings.Join(got, ",") != "t1,t2,t3" {
		t.Fatalf("table.size series = %v, want t1,t2,t3", got)
	}
	st, err := f.query.StoreState(context.Background(), telemetry.AllWorkspaces())
	if err != nil {
		t.Fatal(err)
	}
	if st.DroppedMetricSeries != 2 {
		t.Fatalf("droppedMetricSeries = %d, want 2", st.DroppedMetricSeries)
	}
	want := `[{"source":"_service/svc-d","metric":"table.size","seriesLimit":3,"seriesTtl":null,"series":3}]`
	if raw, _ := json.Marshal(st.DeclaredMetrics); string(raw) != want {
		t.Fatalf("declaredMetrics = %s, want %s", raw, want)
	}
	if n := strings.Count(f.logs.String(), "limit declared by the sender reached"); n != 1 {
		t.Fatalf("want one warning for the declared limit, got %d:\n%s", n, f.logs)
	}

	// Other metrics cannot crowd it out: the shared cap is full, the declared metric still grows.
	f.add(t, f.point("table.size", "t4", limitOf("4")))
	if got := f.series(t, "table.size"); len(got) != 4 {
		t.Fatalf("table.size series = %v, want 4 after the limit grew to 4", got)
	}
}

func TestNewestDeclarationWins(t *testing.T) {
	f := newDeclFixture(t, 1)
	f.add(t, f.point("table.size", "t1", limitOf("1")), f.point("table.size", "t2", limitOf("1")))
	if got := f.series(t, "table.size"); len(got) != 1 {
		t.Fatalf("series = %v, want 1 under limit 1", got)
	}
	f.add(t, f.point("table.size", "t2", limitOf("2")))
	if got := f.series(t, "table.size"); len(got) != 2 {
		t.Fatalf("series = %v, want 2 after the limit grew to 2", got)
	}
	if d := f.declared(t); len(d) != 1 || *d[0].SeriesLimit != 2 || d[0].Series != 2 {
		t.Fatalf("declaredMetrics = %+v, want limit 2 with 2 series", d)
	}

	// A restart keeps the stored declaration.
	f.restart(1)
	f.add(t, f.point("cpu", "a", nil)) // the shared cap of 1 is still free
	if got := f.series(t, "cpu"); len(got) != 1 {
		t.Fatalf("cpu series = %v, want 1: the declared metric must not count against the shared cap", got)
	}

	// The sender stops declaring: the metric shares the cap again, which is full.
	f.add(t, f.point("table.size", "t3", nil))
	if got := f.series(t, "table.size"); len(got) != 2 {
		t.Fatalf("series = %v, want 2: t3 must be dropped by the shared cap", got)
	}
	if d := f.declared(t); len(d) != 0 {
		t.Fatalf("declaredMetrics = %+v, want none after the sender stopped declaring", d)
	}
	metrics, err := f.query.MetricsIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: declSource}, "table.size", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(metrics[0].Metadata) != 0 {
		t.Fatalf("metadata = %v, want empty", metrics[0].Metadata)
	}
}

func TestInvalidDeclarationBehavesAsUndeclared(t *testing.T) {
	f := newDeclFixture(t, 1)
	bad := map[string]string{telemetry.SeriesLimitKey: "lots", telemetry.SeriesTTLKey: "soon", "qits.chart": "pie"}
	f.add(t, f.point("table.size", "t1", bad), f.point("table.size", "t2", bad))
	if got := f.series(t, "table.size"); len(got) != 1 {
		t.Fatalf("series = %v, want 1: an invalid limit shares the cap", got)
	}
	// The same invalid values again, then a different invalid one: still one warning per key.
	f.add(t, f.point("table.size", "t1", bad))
	bad2 := map[string]string{telemetry.SeriesLimitKey: "0", telemetry.SeriesTTLKey: "soon", "qits.chart": "pie"}
	f.add(t, f.point("table.size", "t1", bad2))
	for _, key := range []string{telemetry.SeriesLimitKey, telemetry.SeriesTTLKey} {
		if n := strings.Count(f.logs.String(), "key="+key); n != 1 {
			t.Fatalf("want one warning for %s, got %d:\n%s", key, n, f.logs)
		}
	}
	if d := f.declared(t); len(d) != 0 {
		t.Fatalf("declaredMetrics = %+v, want none for invalid values", d)
	}
	// The metadata is still returned.
	metrics, err := f.query.MetricsIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: declSource}, "table.size", "")
	if err != nil {
		t.Fatal(err)
	}
	if metrics[0].Metadata["qits.chart"] != "pie" || metrics[0].Metadata[telemetry.SeriesLimitKey] != "0" {
		t.Fatalf("metadata = %v", metrics[0].Metadata)
	}
}

func TestDeclaredTTLRemovesStaleSeries(t *testing.T) {
	f := newDeclFixture(t, 500)
	md := map[string]string{telemetry.SeriesLimitKey: "2", telemetry.SeriesTTLKey: "1m"}
	f.add(t, f.point("table.size", "t1", md), f.point("table.size", "t2", md))

	f.clk.advance(50 * time.Second)
	f.add(t, f.point("table.size", "t2", md))
	f.clk.advance(30 * time.Second) // t1: 80s without a point; t2: 30s
	if got := f.series(t, "table.size"); strings.Join(got, ",") != "t2" {
		t.Fatalf("latest-value read = %v, want only t2", got)
	}
	hist, err := f.query.MetricSeriesIn(context.Background(), telemetry.AllWorkspaces(), telemetry.Bucket{Source: declSource}, "table.size", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(hist) != 1 || hist[0].Attributes["series"] != "t2" {
		t.Fatalf("history read = %+v, want only t2", hist)
	}
	if d := f.declared(t); len(d) != 1 || d[0].Series != 1 || *d[0].SeriesTTL != "1m0s" {
		t.Fatalf("declaredMetrics = %+v, want 1 series with ttl 1m0s", d)
	}

	// t1 no longer counts against the limit of 2: t3 fits.
	f.add(t, f.point("table.size", "t3", md))
	if got := f.series(t, "table.size"); strings.Join(got, ",") != "t2,t3" {
		t.Fatalf("series = %v, want t2,t3", got)
	}

	// After a restart the expired series stays out of the count.
	f.restart(500)
	f.add(t, f.point("table.size", "t2", md))
	f.add(t, f.point("table.size", "t4", md)) // t2 and t3 fill the limit
	if got := f.series(t, "table.size"); strings.Join(got, ",") != "t2,t3" {
		t.Fatalf("series after restart = %v, want t2,t3", got)
	}

	// The records search returns no expired series either.
	f.clk.advance(2 * time.Minute)
	filter, err := telemetry.ParseFilterGroups(json.RawMessage(`[{"conditions":[{"field":"kind","op":"exact","value":"metric"}]}]`))
	if err != nil {
		t.Fatal(err)
	}
	res, err := f.query.SearchRecords(context.Background(), telemetry.AllWorkspaces(), filter, declSource, nil, f.clk.now, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Records) != 0 {
		t.Fatalf("records = %+v, want none: every series expired", res.Records)
	}
}

func TestUndeclaredStaleSeriesStayAsBefore(t *testing.T) {
	f := newDeclFixture(t, 2)
	f.add(t, f.point("cpu", "a", nil), f.point("cpu", "b", nil))
	f.clk.advance(24 * time.Hour)
	f.add(t, f.point("cpu", "b", nil), f.point("cpu", "c", nil))
	// Without a TTL, a: no point for a day, keeps its slot and is still returned.
	if got := f.series(t, "cpu"); strings.Join(got, ",") != "a,b" {
		t.Fatalf("series = %v, want a,b", got)
	}
}

func TestMetadataIsReturnedByEveryMetricRead(t *testing.T) {
	f := newDeclFixture(t, 500)
	recv := f.clk.now.UnixMilli()
	req := &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{strKV("service.name", "svc-d")}},
			ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{
				Name: "table.size",
				Metadata: []*commonpb.KeyValue{
					strKV("qits.chart", "pie"),
					strKV("qits.chart.levels", "database,table"),
					strKV("other.key", "dropped"),
					{Key: "qits.series-limit", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 10}}},
				},
				Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{
					TimeUnixNano: uint64(recv) * 1_000_000,
					Attributes:   []*commonpb.KeyValue{strKV("table", "users")},
					Value:        &metricspb.NumberDataPoint_AsInt{AsInt: 8192},
				}}}},
			}, {
				Name: "plain",
				Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{
					TimeUnixNano: uint64(recv) * 1_000_000,
					Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: 1},
				}}}},
			}}}},
		}},
	}
	pts := telemetry.DecodeMetrics(req, recv)
	want := `{"qits.chart":"pie","qits.chart.levels":"database,table","qits.series-limit":"10"}`
	if raw, _ := json.Marshal(telemetry.MetricDtoOf(pts[0]).Metadata); string(raw) != want {
		t.Fatalf("decoded metadata = %s, want %s", raw, want)
	}
	f.add(t, pts...)

	ctx := context.Background()
	latest, err := f.query.MetricsIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: declSource}, "", "")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, m := range latest {
		raw, _ := json.Marshal(m.Metadata)
		got[m.Name] = string(raw)
	}
	if got["table.size"] != want || got["plain"] != "{}" {
		t.Fatalf("latest-value metadata = %v", got)
	}
	hist, err := f.query.MetricSeriesIn(ctx, telemetry.AllWorkspaces(), telemetry.Bucket{Source: declSource}, "table.size", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if raw, _ := json.Marshal(hist[0].Metadata); string(raw) != want {
		t.Fatalf("history metadata = %s, want %s", raw, want)
	}
	filter, err := telemetry.ParseFilterGroups(json.RawMessage(`[{"conditions":[{"field":"name","op":"exact","value":"table.size"}]}]`))
	if err != nil {
		t.Fatal(err)
	}
	res, err := f.query.SearchRecords(ctx, telemetry.AllWorkspaces(), filter, declSource, nil, f.clk.now, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Records) != 1 {
		t.Fatalf("records = %+v, want 1", res.Records)
	}
	if raw, _ := json.Marshal(recordOf[telemetry.TelemetryMetricDto](res.Records[0]).Metadata); string(raw) != want {
		t.Fatalf("records metadata = %s, want %s", raw, want)
	}

	// Dropping the source drops its declarations.
	if err := f.ring.DropSource(ctx, declSource, ""); err != nil {
		t.Fatal(err)
	}
	decls, err := f.ring.LoadDeclarations(ctx, declSource)
	if err != nil {
		t.Fatal(err)
	}
	if len(decls) != 0 {
		t.Fatalf("declarations after DropSource = %v, want none", decls)
	}
}

func TestParseDeclaration(t *testing.T) {
	cases := []struct {
		md      map[string]string
		limit   int
		ttl     time.Duration
		invalid string
	}{
		{nil, 0, 0, ""},
		{map[string]string{"qits.chart": "pie"}, 0, 0, ""},
		{map[string]string{telemetry.SeriesLimitKey: " 380 ", telemetry.SeriesTTLKey: "15m"}, 380, 15 * time.Minute, ""},
		{map[string]string{telemetry.SeriesLimitKey: "-1"}, 0, 0, telemetry.SeriesLimitKey},
		{map[string]string{telemetry.SeriesLimitKey: "1.5"}, 0, 0, telemetry.SeriesLimitKey},
		{map[string]string{telemetry.SeriesTTLKey: "0s"}, 0, 0, telemetry.SeriesTTLKey},
		{map[string]string{telemetry.SeriesTTLKey: "15"}, 0, 0, telemetry.SeriesTTLKey},
		{map[string]string{telemetry.SeriesTTLKey: "59s"}, 0, 0, telemetry.SeriesTTLKey},
		{map[string]string{telemetry.SeriesTTLKey: "1m"}, 0, time.Minute, ""},
	}
	for _, c := range cases {
		d := telemetry.ParseDeclaration(c.md)
		if d.Limit != c.limit || d.TTL != c.ttl || strings.Join(d.Invalid, ",") != c.invalid || d.Metadata == nil {
			t.Errorf("ParseDeclaration(%v) = %+v", c.md, d)
		}
		if d.Declares() != (c.limit > 0 || c.ttl > 0) {
			t.Errorf("Declares(%v) = %v", c.md, d.Declares())
		}
	}
	d := telemetry.ParseDeclaration(map[string]string{telemetry.SeriesTTLKey: "1m"})
	if d.Expired(0, 60_000) || !d.Expired(0, 60_001) {
		t.Errorf("Expired is wrong at the edge")
	}
	if (telemetry.MetricDeclaration{}).Expired(0, 1<<60) {
		t.Errorf("no TTL must never expire")
	}
}

func TestDeclaredMetricsPerSourceAreCapped(t *testing.T) {
	f := newDeclFixture(t, 2)
	f.add(t,
		f.point("m1", "a", limitOf("1")),
		f.point("m2", "a", limitOf("1")),
		f.point("m3", "a", limitOf("1")), // a third declared metric: over the cap of 2
	)
	f.add(t, f.point("m4", "a", limitOf("1")))
	decls, err := f.ring.LoadDeclarations(context.Background(), declSource)
	if err != nil {
		t.Fatal(err)
	}
	if len(decls) != 2 || decls["m1"].Limit != 1 || decls["m2"].Limit != 1 {
		t.Fatalf("declarations = %v, want only m1 and m2", decls)
	}
	if n := strings.Count(f.logs.String(), "declarations cap reached"); n != 1 {
		t.Fatalf("want one warning for the declarations cap, got %d:\n%s", n, f.logs)
	}
	// m3 and m4 behave as undeclared: they share the cap of 2.
	if got := f.series(t, "m3"); len(got) != 1 {
		t.Fatalf("m3 series = %v, want 1 in the shared cap", got)
	}
}

func TestMetadataIsBounded(t *testing.T) {
	f := newDeclFixture(t, 500)
	md := map[string]string{"qits.long": strings.Repeat("x", telemetry.MaxMetadataValueBytes+1)}
	for i := 0; i < 20; i++ {
		md[fmt.Sprintf("qits.k%02d", i)] = "v"
	}
	f.add(t, f.point("m", "a", md))
	f.add(t, f.point("m", "a", md))
	decls, err := f.ring.LoadDeclarations(context.Background(), declSource)
	if err != nil {
		t.Fatal(err)
	}
	got := decls["m"].Metadata
	if len(got) != telemetry.MaxMetadataKeys || got["qits.k00"] != "v" || got["qits.k15"] != "v" {
		t.Fatalf("metadata = %v, want qits.k00..qits.k15", got)
	}
	if _, has := got["qits.long"]; has {
		t.Fatalf("the long value must be dropped")
	}
	if n := strings.Count(f.logs.String(), "over its bounds"); n != 1 {
		t.Fatalf("want one warning for the bounds, got %d:\n%s", n, f.logs)
	}

	// Decoding bounds the metadata too, so the live stream stays small.
	var kvs []*commonpb.KeyValue
	for i := 0; i < 20; i++ {
		kvs = append(kvs, strKV(fmt.Sprintf("qits.k%02d", i), "v"))
	}
	req := &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{
			Name: "m", Metadata: kvs,
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{{}}}},
		}}}},
	}}}
	if pts := telemetry.DecodeMetrics(req, 1); len(pts[0].Metadata) != telemetry.MaxMetadataKeys {
		t.Fatalf("decoded metadata has %d keys, want %d", len(pts[0].Metadata), telemetry.MaxMetadataKeys)
	}
	if out, cut := telemetry.BoundMetadata(map[string]string{"qits.a": "b"}); cut || len(out) != 1 {
		t.Fatalf("small metadata must pass unchanged")
	}
}

func TestDeclarationNeedsAnAcceptedSeries(t *testing.T) {
	f := newDeclFixture(t, 1)
	f.add(t, f.point("cpu", "a", nil))                                           // fills the shared cap
	f.add(t, f.point("x", "a", map[string]string{"qits.chart": "pie"}))          // dropped: no series, no declaration
	f.add(t, f.point("y", "a", map[string]string{telemetry.SeriesTTLKey: "5m"})) // dropped too
	decls, err := f.ring.LoadDeclarations(context.Background(), declSource)
	if err != nil {
		t.Fatal(err)
	}
	if len(decls) != 0 {
		t.Fatalf("declarations = %v, want none: no series of x or y was accepted", decls)
	}
	// With its own limit the series is accepted, so the declaration is stored.
	f.add(t, f.point("x", "a", map[string]string{"qits.chart": "pie", telemetry.SeriesLimitKey: "1"}))
	decls, err = f.ring.LoadDeclarations(context.Background(), declSource)
	if err != nil {
		t.Fatal(err)
	}
	if decls["x"].Limit != 1 || decls["x"].Metadata["qits.chart"] != "pie" {
		t.Fatalf("declarations = %v, want x with limit 1", decls)
	}
}

func TestShortTTLIsIgnored(t *testing.T) {
	f := newDeclFixture(t, 500)
	md := map[string]string{telemetry.SeriesTTLKey: "1s"}
	f.add(t, f.point("m", "a", md))
	f.clk.advance(10 * time.Second)
	f.add(t, f.point("m", "b", md))
	if got := f.series(t, "m"); strings.Join(got, ",") != "a,b" {
		t.Fatalf("series = %v, want a,b: a TTL under 1m is ignored", got)
	}
	if n := strings.Count(f.logs.String(), "key="+telemetry.SeriesTTLKey); n != 1 {
		t.Fatalf("want one warning for the short TTL, got %d:\n%s", n, f.logs)
	}
}

func TestDeclarationGoesWhenItsPointsRotateOut(t *testing.T) {
	pool := testkit.OpenDB(t)
	clk := &clock{now: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)}
	ring := telemetry.NewRingStore(pool, telemetry.RingConfig{
		SegmentCount:   2,
		KindQuotaBytes: 4000, // 2000 bytes per segment
		Now:            clk.Now,
	})
	ctx := context.Background()
	add := func(p telemetry.MetricPoint) {
		t.Helper()
		if err := ring.AddMetrics(ctx, []telemetry.MetricPoint{p}); err != nil {
			t.Fatal(err)
		}
	}
	declaredPoint := makeGaugeMetric("svc-d", "old", "a", 1, clk.now.UnixMilli())
	declaredPoint.Metadata = map[string]string{"qits.chart": "pie"}
	add(declaredPoint)
	if decls, err := ring.LoadDeclarations(ctx, declSource); err != nil || len(decls) != 1 {
		t.Fatalf("declarations = %v, %v; want old", decls, err)
	}
	// Fill both segments with another metric until old's points rotate out.
	for i := 0; i < 100; i++ {
		add(makeGaugeMetric("svc-d", "new", "a", float64(i), clk.now.UnixMilli()))
	}
	decls, err := ring.LoadDeclarations(ctx, declSource)
	if err != nil {
		t.Fatal(err)
	}
	if len(decls) != 0 {
		t.Fatalf("declarations = %v, want none: old has no stored points left", decls)
	}
}

func strKV(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}
