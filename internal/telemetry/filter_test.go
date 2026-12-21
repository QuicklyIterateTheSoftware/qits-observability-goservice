package telemetry_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

// Ported from TelemetryFilterTest: the matcher, field by op, against records built by hand.

const (
	fTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
	fSpanID = "00f067aa0ba902b7"
)

var fResource = map[string]string{
	"service.name":                "qits-ci",
	"service.version":             "2026.912.101500",
	"deployment.environment.name": "dev",
}

// fLog is an ERROR log inside a trace, with dotted attribute keys.
var fLog = telemetry.StoredLog{
	EpochNanos: 1, SeverityNumber: 17, SeverityText: "ERROR", Body: "Connection refused by qits-githost",
	TraceID: fTrace, SpanID: fSpanID, ServiceName: "qits-ci",
	Attributes:         map[string]string{"exception.type": "java.net.ConnectException", "retry.count": "42", "cached": "true"},
	ResourceAttributes: fResource, ReceivedAtMillis: 1000,
}

// fSpan is an ERROR span with an exception event.
var fSpan = telemetry.StoredSpan{
	TraceID: fTrace, SpanID: fSpanID, ServiceName: "qits-ci", ScopeName: "scope", Name: "GET /ci/api/runs",
	Kind: "SERVER", StartEpochNanos: 1, EndEpochNanos: 2, Status: "ERROR", StatusMessage: "boom",
	Attributes:         map[string]string{"http.route": "/ci/api/runs"},
	Events:             []telemetry.SpanEvent{telemetry.NewSpanEvent("exception", 1, map[string]string{"exception.type": "java.lang.IllegalStateException"})},
	ResourceAttributes: fResource, ReceivedAtMillis: 1000,
}

var fMetric = telemetry.MetricPoint{
	Name: "jvm.memory.used", Unit: "By", Type: "GAUGE", Value: 12.5, EpochNanos: 1,
	Attributes: map[string]string{"pool": "heap"}, ServiceName: "qits-ci", ResourceAttributes: fResource, ReceivedAtMillis: 1000,
}

// fBareLog has no trace, no severity, no service and no body.
var fBareLog = telemetry.StoredLog{EpochNanos: 1, Attributes: map[string]string{}, ResourceAttributes: map[string]string{}, ReceivedAtMillis: 1000}

var fQuietSpan = telemetry.StoredSpan{
	TraceID: fTrace, SpanID: fSpanID, ServiceName: "qits-ci", ScopeName: "scope", Name: "GET /fine", Kind: "SERVER",
	StartEpochNanos: 1, EndEpochNanos: 2, Status: "UNSET", Attributes: map[string]string{}, Events: []telemetry.SpanEvent{},
	ResourceAttributes: fResource, ReceivedAtMillis: 1000,
}

func mustParse(t testing.TB, frame string) *telemetry.Filter {
	t.Helper()
	f, err := telemetry.ParseSubscribeFrame([]byte(frame))
	if err != nil {
		t.Fatalf("parse %s: %v", frame, err)
	}
	return f
}

func group(t testing.TB, conditions ...string) *telemetry.Filter {
	t.Helper()
	return mustParse(t, `{"subscribe":[{"conditions":[`+strings.Join(conditions, ",")+`]}]}`)
}

func cond(field, op, valueJSON string) string {
	return fmt.Sprintf(`{"field":%q,"op":%q,"value":%s}`, field, op, valueJSON)
}

func keyed(field, key, op, valueJSON string) string {
	return fmt.Sprintf(`{"field":%q,"key":%q,"op":%q,"value":%s}`, field, key, op, valueJSON)
}

func str(v string) string { return fmt.Sprintf("%q", v) }

func refusal(t testing.TB, frame string) string {
	t.Helper()
	_, err := telemetry.ParseSubscribeFrame([]byte(frame))
	if err == nil {
		t.Fatalf("frame %s was accepted", frame)
	}
	return err.Error()
}

func matches(f *telemetry.Filter, record any) bool {
	switch r := record.(type) {
	case telemetry.StoredLog:
		return f.MatchesLog(r)
	case telemetry.StoredSpan:
		return f.MatchesSpan(r)
	case telemetry.MetricPoint:
		return f.MatchesMetric(r)
	}
	panic(fmt.Sprintf("not a record: %T", record))
}

type verdict struct {
	filter *telemetry.Filter
	record any
	want   bool
	label  string
}

func checkVerdicts(t *testing.T, vs []verdict) {
	t.Helper()
	for i, v := range vs {
		if got := matches(v.filter, v.record); got != v.want {
			t.Errorf("#%d %s: matches = %v, want %v", i, v.label, got, v.want)
		}
	}
}

func TestFilterKind(t *testing.T) {
	logs := group(t, cond("kind", "exact", str("log")))
	checkVerdicts(t, []verdict{
		{logs, fLog, true, "kind exact log on a log"},
		{logs, fSpan, false, "kind exact log on a span"},
		{logs, fMetric, false, "kind exact log on a metric"},
		{group(t, cond("kind", "exact", str("span"))), fSpan, true, "span"},
		{group(t, cond("kind", "exact", str("metric"))), fMetric, true, "metric"},
		// every op
		{group(t, cond("kind", "prefix", str("sp"))), fSpan, true, "prefix sp"},
		{group(t, cond("kind", "prefix", str("sp"))), fLog, false, "prefix sp on a log"},
		{group(t, cond("kind", "contains", str("ETR"))), fMetric, true, "contains ignores case"},
		{group(t, cond("kind", "exists", "true")), fLog, true, "exists true"},
		{group(t, cond("kind", "exists", "false")), fSpan, false, "exists false"},
	})
}

func TestFilterServiceIsTheResourceServiceNameOnEveryKind(t *testing.T) {
	for op, value := range map[string]string{"exact": "qits-ci", "prefix": "qits-", "contains": "CI"} {
		f := group(t, cond("service", op, str(value)))
		for _, r := range []any{fLog, fSpan, fMetric} {
			if !matches(f, r) {
				t.Errorf("service %s %q on %T", op, value, r)
			}
		}
	}
	checkVerdicts(t, []verdict{
		{group(t, cond("service", "exact", str("qits-cd"))), fLog, false, "other service"},
		{group(t, cond("service", "prefix", str("ci"))), fLog, false, "prefix is anchored"},
		// an empty service name is absent
		{group(t, cond("service", "exists", "false")), fBareLog, true, "empty is absent"},
		{group(t, cond("service", "exists", "true")), fBareLog, false, "empty does not exist"},
		{group(t, cond("service", "exact", str(""))), fBareLog, false, "empty never equals"},
		{group(t, cond("service", "prefix", str(""))), fBareLog, false, "empty has no prefix"},
		{group(t, cond("service", "exists", "true")), fLog, true, "present exists"},
	})
}

func TestFilterIdsMatchLogsAndSpans(t *testing.T) {
	for _, c := range []struct{ field, id, start string }{{"traceId", fTrace, "4bf92f"}, {"spanId", fSpanID, "00f067"}} {
		for _, f := range []*telemetry.Filter{
			group(t, cond(c.field, "exact", str(c.id))),
			group(t, cond(c.field, "prefix", str(c.start))),
			group(t, cond(c.field, "contains", str(strings.ToUpper(c.start)))),
			group(t, cond(c.field, "exists", "true")),
		} {
			if !f.MatchesLog(fLog) || !f.MatchesSpan(fSpan) || f.MatchesMetric(fMetric) {
				t.Errorf("%s: log=%v span=%v metric=%v", c.field, f.MatchesLog(fLog), f.MatchesSpan(fSpan), f.MatchesMetric(fMetric))
			}
		}
		checkVerdicts(t, []verdict{
			{group(t, cond(c.field, "exact", str("ffff"))), fLog, false, c.field + " other id"},
			{group(t, cond(c.field, "exists", "false")), fBareLog, true, c.field + " empty id is absent"},
			{group(t, cond(c.field, "exists", "false")), fMetric, true, c.field + " a metric has none"},
		})
	}
}

func TestFilterSeverityMinTakesTheBandNames(t *testing.T) {
	for name, want := range map[string]bool{
		"TRACE": true, "DEBUG": true, "INFO": true, "WARN": true, "ERROR": true, "FATAL": false,
		"warn": true, "WARNING": true, "error": true,
	} {
		if got := group(t, cond("severity", "min", str(name))).MatchesLog(fLog); got != want {
			t.Errorf("min %s on an ERROR log = %v, want %v", name, got, want)
		}
	}
}

func TestFilterSeverityMinTakesNumbersAsStringOrNumber(t *testing.T) {
	for valueJSON, want := range map[string]bool{`"1"`: true, `"17"`: true, `"18"`: false, "17": true, "18": false, "24": false} {
		if got := group(t, cond("severity", "min", valueJSON)).MatchesLog(fLog); got != want {
			t.Errorf("min %s = %v, want %v", valueJSON, got, want)
		}
	}
}

func TestFilterSeverityNamesMapToTheQueryAPIFloors(t *testing.T) {
	warn2 := telemetry.StoredLog{EpochNanos: 1, SeverityNumber: 14, SeverityText: "WARN2", Body: "b", ServiceName: "s"}
	info4 := telemetry.StoredLog{EpochNanos: 1, SeverityNumber: 12, SeverityText: "INFO4", Body: "b", ServiceName: "s"}
	warn := group(t, cond("severity", "min", str("WARN")))
	checkVerdicts(t, []verdict{
		{warn, warn2, true, "WARN2 >= WARN"},
		{warn, info4, false, "INFO4 < WARN"},
		{group(t, cond("severity", "min", str("INFO"))), info4, true, "INFO4 >= INFO"},
		// a log with no severity fails every floor
		{group(t, cond("severity", "min", str("TRACE"))), fBareLog, false, "no severity vs TRACE"},
		{group(t, cond("severity", "min", "1")), fBareLog, false, "no severity vs 1"},
		{group(t, cond("severity", "exists", "false")), fBareLog, true, "no severity is absent"},
		// severity compares as the number string
		{group(t, cond("severity", "exact", str("17"))), fLog, true, "exact \"17\""},
		{group(t, cond("severity", "exact", "17")), fLog, true, "exact 17"},
		{group(t, cond("severity", "exact", str("ERROR"))), fLog, false, "exact ERROR is not the number"},
		{group(t, cond("severity", "prefix", str("1"))), fLog, true, "prefix 1"},
		{group(t, cond("severity", "contains", str("7"))), fLog, true, "contains 7"},
		{group(t, cond("severity", "exists", "true")), fLog, true, "exists"},
	})
}

func TestFilterASeverityFloorOutsideTheScaleIsRefused(t *testing.T) {
	for _, v := range []string{`"LOUD"`, `"0"`, `"25"`, "25", "0", "17.5", "true", "null", "{}", `""`} {
		got := refusal(t, `{"subscribe":[{"conditions":[`+cond("severity", "min", v)+`]}]}`)
		if !strings.Contains(got, "'min' needs TRACE, DEBUG, INFO, WARN, ERROR, FATAL or a number 1-24") {
			t.Errorf("min %s: %s", v, got)
		}
	}
	got := refusal(t, `{"subscribe":[{"conditions":[{"field":"severity","op":"min"}]}]}`)
	if !strings.Contains(got, "'min' needs") {
		t.Errorf("min without a value: %s", got)
	}
	if got := refusal(t, `{"subscribe":[{"conditions":[`+cond("body", "min", str("ERROR"))+`]}]}`); !strings.Contains(got, "'min' applies to severity only") {
		t.Errorf("min on body: %s", got)
	}
}

func TestFilterBodyIsTheLogMessage(t *testing.T) {
	checkVerdicts(t, []verdict{
		{group(t, cond("body", "exact", str("Connection refused by qits-githost"))), fLog, true, "exact"},
		{group(t, cond("body", "prefix", str("Connection"))), fLog, true, "prefix"},
		{group(t, cond("body", "prefix", str("connection"))), fLog, false, "prefix is exact case"},
		{group(t, cond("body", "contains", str("connection REFUSED"))), fLog, true, "contains ignores case"},
		{group(t, cond("body", "exists", "true")), fLog, true, "exists"},
		{group(t, cond("body", "exists", "false")), fBareLog, true, "empty body is absent"},
	})
}

func TestFilterNameStatusEvent(t *testing.T) {
	checkVerdicts(t, []verdict{
		{group(t, cond("name", "exact", str("GET /ci/api/runs"))), fSpan, true, "span name"},
		{group(t, cond("name", "prefix", str("jvm."))), fMetric, true, "metric name prefix"},
		{group(t, cond("name", "contains", str("MEMORY"))), fMetric, true, "metric name contains"},
		{group(t, cond("name", "exists", "true")), fSpan, true, "span has a name"},
		{group(t, cond("name", "exists", "true")), fLog, false, "a log has no name"},

		{group(t, cond("status", "exact", str("ERROR"))), fSpan, true, "status ERROR"},
		{group(t, cond("status", "exact", str("ERROR"))), fQuietSpan, false, "quiet is not ERROR"},
		{group(t, cond("status", "exact", str("UNSET"))), fQuietSpan, true, "quiet is UNSET"},
		{group(t, cond("status", "contains", str("err"))), fSpan, true, "status contains"},
		{group(t, cond("status", "prefix", str("ER"))), fSpan, true, "status prefix"},
		{group(t, cond("status", "exists", "true")), fLog, false, "a log has no status"},

		{group(t, cond("event", "exact", str("exception"))), fSpan, true, "event exact"},
		{group(t, cond("event", "prefix", str("exc"))), fSpan, true, "event prefix"},
		{group(t, cond("event", "contains", str("CEPT"))), fSpan, true, "event contains"},
		{group(t, cond("event", "exists", "true")), fSpan, true, "event exists"},
		{group(t, cond("event", "exists", "true")), fQuietSpan, false, "no events is absent"},
		{group(t, cond("event", "exists", "false")), fQuietSpan, true, "no events: exists false"},
		{group(t, cond("event", "exact", str("exception"))), fLog, false, "a log has no events"},
	})
	// An event without a name contributes no value.
	nameless := fQuietSpan
	nameless.Events = []telemetry.SpanEvent{telemetry.NewSpanEvent("", 1, nil)}
	if !group(t, cond("event", "exists", "false")).MatchesSpan(nameless) {
		t.Error("a nameless event must read as absent")
	}
}

func TestFilterAttributeAndResource(t *testing.T) {
	key := "exception.type"
	checkVerdicts(t, []verdict{
		{group(t, keyed("attribute", key, "exact", str("java.net.ConnectException"))), fLog, true, "dotted exact"},
		{group(t, keyed("attribute", key, "prefix", str("java.net."))), fLog, true, "dotted prefix"},
		{group(t, keyed("attribute", key, "contains", str("connectexception"))), fLog, true, "dotted contains"},
		{group(t, keyed("attribute", key, "exists", "true")), fLog, true, "dotted exists"},
		{group(t, keyed("attribute", "http.route", "exact", str("/ci/api/runs"))), fSpan, true, "span attribute"},
		{group(t, keyed("attribute", "pool", "exact", str("heap"))), fMetric, true, "metric attribute"},
		// a missing attribute key is absent
		{group(t, keyed("attribute", "nope.nope", "exact", str(""))), fLog, false, "missing exact empty"},
		{group(t, keyed("attribute", "nope.nope", "exists", "true")), fLog, false, "missing exists"},
		{group(t, keyed("attribute", "nope.nope", "exists", "false")), fLog, true, "missing exists false"},
		{group(t, keyed("attribute", "exception.type", "exists", "true")), fSpan, false, "span exception attrs live on the event"},
		// values compare as strings
		{group(t, keyed("attribute", "retry.count", "exact", "42")), fLog, true, "number value"},
		{group(t, keyed("attribute", "retry.count", "exact", str("42"))), fLog, true, "string value"},
		{group(t, keyed("attribute", "cached", "exact", "true")), fLog, true, "boolean value"},
		{group(t, keyed("attribute", "retry.count", "exact", "-42")), fLog, false, "negative number value"},
		// resource on every kind
		{group(t, keyed("resource", "service.version", "prefix", str("2026.912."))), fLog, true, "resource log"},
		{group(t, keyed("resource", "service.version", "prefix", str("2026.912."))), fSpan, true, "resource span"},
		{group(t, keyed("resource", "service.version", "prefix", str("2026.912."))), fMetric, true, "resource metric"},
		{group(t, keyed("resource", "deployment.environment.name", "exact", str("dev"))), fSpan, true, "resource exact"},
		{group(t, keyed("resource", "deployment.environment.name", "contains", str("DE"))), fMetric, true, "resource contains"},
		{group(t, keyed("resource", "qits.workspace.id", "exists", "false")), fLog, true, "resource absent"},
		{group(t, keyed("resource", "service.version", "exists", "true")), fBareLog, false, "bare log has no resource"},
	})
	for frame, want := range map[string]string{
		cond("attribute", "exists", "true"):                           "field 'attribute' needs a 'key'",
		keyed("resource", "", "exists", "true"):                       "field 'resource' needs a 'key'",
		`{"field":"attribute","key":null,"op":"exists","value":true}`: "field 'attribute' needs a 'key'",
	} {
		if got := refusal(t, `{"subscribe":[{"conditions":[`+frame+`]}]}`); !strings.Contains(got, want) {
			t.Errorf("%s: %s", frame, got)
		}
	}
}

func TestFilterAFieldTheKindDoesNotHaveFailsEveryOpExceptExistsFalse(t *testing.T) {
	missing := []struct {
		field  string
		record any
	}{
		{"name", fLog}, {"status", fLog}, {"event", fLog},
		{"body", fSpan}, {"severity", fSpan},
		{"traceId", fMetric}, {"spanId", fMetric}, {"severity", fMetric}, {"body", fMetric}, {"status", fMetric}, {"event", fMetric},
	}
	for _, m := range missing {
		label := fmt.Sprintf("%s on %T", m.field, m.record)
		vs := []verdict{
			{group(t, cond(m.field, "exact", str(""))), m.record, false, label},
			{group(t, cond(m.field, "exact", str("x"))), m.record, false, label},
			{group(t, cond(m.field, "prefix", str(""))), m.record, false, label},
			{group(t, cond(m.field, "contains", str(""))), m.record, false, label},
			{group(t, cond(m.field, "exists", "true")), m.record, false, label},
			{group(t, cond(m.field, "exists", "false")), m.record, true, label},
		}
		if m.field == "severity" {
			vs = append(vs, verdict{group(t, cond("severity", "min", "1")), m.record, false, label})
		}
		checkVerdicts(t, vs)
	}
}

func TestFilterGroups(t *testing.T) {
	errorLogs := group(t, cond("kind", "exact", str("log")), cond("severity", "min", str("ERROR")))
	either := mustParse(t, `{"subscribe":[{"conditions":[`+cond("kind", "exact", str("metric"))+`]},{"conditions":[`+cond("status", "exact", str("ERROR"))+`]}]}`)
	everything := mustParse(t, `{"subscribe":[{"conditions":[]}]}`)
	checkVerdicts(t, []verdict{
		// conditions in a group are ANDed
		{errorLogs, fLog, true, "error log"},
		{errorLogs, fSpan, false, "not a log"},
		{group(t, cond("kind", "exact", str("log")), cond("service", "exact", str("qits-cd"))), fLog, false, "second condition fails"},
		// groups are ORed
		{either, fMetric, true, "first group"},
		{either, fSpan, true, "second group"},
		{either, fQuietSpan, false, "neither group"},
		{either, fLog, false, "neither group (log)"},
		// an empty group matches everything
		{everything, fLog, true, "everything log"},
		{everything, fBareLog, true, "everything bare"},
		{everything, fSpan, true, "everything span"},
		{everything, fMetric, true, "everything metric"},
	})
	if everything.IsEmpty() {
		t.Error("an empty group is not an empty filter")
	}

	nothing := mustParse(t, `{"subscribe":[]}`)
	if nothing != telemetry.FilterNothing || !nothing.IsEmpty() {
		t.Errorf("an empty subscribe must be FilterNothing")
	}
	checkVerdicts(t, []verdict{
		{nothing, fLog, false, "nothing log"},
		{nothing, fSpan, false, "nothing span"},
		{nothing, fMetric, false, "nothing metric"},
	})
	var nilFilter *telemetry.Filter
	if !nilFilter.IsEmpty() || nilFilter.MatchesLog(fLog) || nilFilter.MatchesSpan(fSpan) || nilFilter.MatchesMetric(fMetric) {
		t.Error("a nil filter matches nothing")
	}
}

func TestFilterAMalformedFrameIsRefusedWithAReason(t *testing.T) {
	cases := []struct{ frame, reason string }{
		{`[]`, "a frame must be a JSON object"},
		{`"subscribe"`, "a frame must be a JSON object"},
		{`null`, "a frame must be a JSON object"},
		{`{"subscribe"`, "not JSON"},
		{``, "not JSON"},
		{`{}`, "'subscribe' must be an array of groups"},
		{`{"subscribe":null}`, "'subscribe' must be an array of groups"},
		{`{"subscribe":"x"}`, "'subscribe' must be an array of groups"},
		{`{"subscribe":{}}`, "'subscribe' must be an array of groups"},
		{`{"subscribe":[1]}`, "group 0 must be an object"},
		{`{"subscribe":[null]}`, "group 0 must be an object"},
		{`{"subscribe":[{}]}`, "group 0: 'conditions' must be an array"},
		{`{"subscribe":[{"conditions":null}]}`, "group 0: 'conditions' must be an array"},
		{`{"subscribe":[{"conditions":[]},{"conditions":{}}]}`, "group 1: 'conditions' must be an array"},
		{`{"subscribe":[{"conditions":["kind=log"]}]}`, "group 0, condition 0 must be an object"},
		{`{"subscribe":[{"conditions":[null]}]}`, "group 0, condition 0 must be an object"},
		{`{"subscribe":[{"conditions":[{"field":"level","op":"min","value":"ERROR"}]}]}`, "unknown field 'level'"},
		{`{"subscribe":[{"conditions":[{"op":"exact","value":"x"}]}]}`, "unknown field (missing)"},
		{`{"subscribe":[{"conditions":[{"field":null,"op":"exact","value":"x"}]}]}`, "unknown field (missing)"},
		{`{"subscribe":[{"conditions":[{"field":5,"op":"exact","value":"x"}]}]}`, "unknown field (missing)"},
		{`{"subscribe":[{"conditions":[{"field":"kind","op":"equals","value":"log"}]}]}`, "unknown op 'equals'"},
		{`{"subscribe":[{"conditions":[{"field":"kind","value":"log"}]}]}`, "unknown op (missing)"},
		{`{"subscribe":[{"conditions":[{"field":"kind","op":"exists","value":"true"}]}]}`, "'exists' needs a boolean value"},
		{`{"subscribe":[{"conditions":[{"field":"kind","op":"exists"}]}]}`, "'exists' needs a boolean value"},
		{`{"subscribe":[{"conditions":[{"field":"kind","op":"exists","value":null}]}]}`, "'exists' needs a boolean value"},
		{`{"subscribe":[{"conditions":[{"field":"kind","op":"exact"}]}]}`, "'exact' needs a string value"},
		{`{"subscribe":[{"conditions":[{"field":"kind","op":"prefix","value":null}]}]}`, "'prefix' needs a string value"},
		{`{"subscribe":[{"conditions":[{"field":"kind","op":"contains","value":["x"]}]}]}`, "'contains' needs a string value"},
		{`{"subscribe":[{"conditions":[{"field":"kind","op":"exact","value":{"a":1}}]}]}`, "'exact' needs a string value"},
	}
	for _, c := range cases {
		if got := refusal(t, c.frame); !strings.Contains(got, c.reason) {
			t.Errorf("%s: got %q, want it to contain %q", c.frame, got, c.reason)
		}
	}
}

func TestParseFilterGroupsDirectly(t *testing.T) {
	for _, raw := range []string{"", "null", `"x"`} {
		if _, err := telemetry.ParseFilterGroups(json.RawMessage(raw)); err == nil || !strings.Contains(err.Error(), "'subscribe' must be an array of groups") {
			t.Errorf("groups %q: %v", raw, err)
		}
	}
	f, err := telemetry.ParseFilterGroups(json.RawMessage(`[{"conditions":[{"field":"kind","op":"exact","value":"log"}]}]`))
	if err != nil || !f.MatchesLog(fLog) || f.MatchesSpan(fSpan) {
		t.Errorf("groups parse: %v", err)
	}
}
