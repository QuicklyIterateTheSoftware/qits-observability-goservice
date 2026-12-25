package contracts_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"slices"
	"testing"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"

	"qits.wohlben.eu/qits-integrations-golib/contracts"

	"qits.wohlben.eu/qits-observability-goservice/internal/testkit"
)

// scenarios are the recordings of the events no request publishes.
func scenarios(t *testing.T, env *testkit.Env) []contracts.EventScenario {
	return []contracts.EventScenario{
		{Name: "error-log-flushed", Run: func(ctx context.Context) error { return errorLogFlushed(ctx, t, env) }},
	}
}

// errorLogFlushed sends one ERROR log of an error never seen before and flushes
// the window, as main's loop does: ErrorIssueOpened. The log has a version, an
// exception type and a stack trace, because serviceVersion, exceptionType and
// location are left out of the event without them and qits-projects-goservice
// reads all three.
func errorLogFlushed(ctx context.Context, t *testing.T, env *testkit.Env) error {
	env.Reset(t)
	env.Clock.FixAt(fixedNow)
	body, err := proto.Marshal(&collogspb.ExportLogsServiceRequest{
		ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				kv("service.name", serviceName),
				kv("service.version", rulesVersion),
			}},
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
				TimeUnixNano:   uint64(t0.UnixNano()),
				SeverityNumber: logspb.SeverityNumber_SEVERITY_NUMBER_ERROR,
				SeverityText:   "ERROR",
				Body:           &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "invoice store unreachable"}},
				TraceId:        mustHex(failedTraceID),
				SpanId:         mustHex(failedRootSpanID),
				Attributes: []*commonpb.KeyValue{
					kv("exception.type", "java.lang.IllegalStateException"),
					kv("exception.message", "invoice store unreachable"),
					kv("exception.stacktrace", "java.lang.IllegalStateException: invoice store unreachable\n\tat eu.example.InvoiceResource.list(InvoiceResource.java:42)\n"),
				},
			}}}},
		}},
	})
	if err != nil {
		return err
	}
	// To env.URL, not through signed: the token has to be this sender's own.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, env.URL+"/observability/api/otel/v1/logs", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Authorization", "Bearer "+env.Idp.Mint(t, "dev-"+serviceName, "qits:system"))

	env.Publisher.Take() // what the set-up published
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("the export of the log answered %d", res.StatusCode)
	}
	env.IssueAgg.Flush(ctx)
	// Flush only logs a database error, and a refused log is a 200 too.
	if got := env.Publisher.Names(); !slices.Equal(got, []string{"ErrorIssueOpened"}) {
		return fmt.Errorf("the flush published %v, want one ErrorIssueOpened", got)
	}
	return nil
}
