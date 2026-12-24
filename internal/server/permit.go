package server

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

const (
	roleTargetRunner = "qits:target-runner"
	kindTargetRunner = "target-runner"

	// qits-landing also passes on what browsers send, and marks it with
	// sourceHeader; under its own name a browser could open its error issues.
	landing        = "qits-landing"
	landingBrowser = "qits-landing-browser"
	sourceHeader   = "X-Qits-Telemetry-Source"
	sourceBrowser  = "browser"

	// qits-system-go measures the memory of every container, and writes it under
	// the name of the application in it.
	memorySampler = "qits-system-go"
	memoryMetrics = "container.memory."

	// A target runner writes as itself, and as the target it runs on.
	runnerService     = "qits-system-runner"
	runnerIDAttribute = "qits.system.runner.id"
	targetPrefix      = "qits-target-"

	// Why the rule refuses.
	reasonUnsigned    = "unsigned"
	reasonNoRole      = "no_sender_role"
	reasonForeignName = "foreign_name"
)

// permit is what a token may write (README.md, "Who may send them").
type permit struct {
	// refusal is why it may write nothing, or empty.
	refusal string
	// name is the service it writes as.
	name string
	// runner is the id of a target runner, empty for everyone else.
	runner string
	// memory lets it write the container memory of every other service too.
	memory bool
}

// permitOf judges a request by its checked token, nil without a valid one.
// Workspaces are not its business.
func permitOf(environment string, claims *auth.Claims, source string) permit {
	if claims == nil {
		return permit{refusal: reasonUnsigned}
	}
	if claims.HasRole(roleTargetRunner) && claims.ContextKind == kindTargetRunner {
		if id, _ := claimsIn(claims.Raw)["context_id"].(string); id != "" {
			return permit{name: targetPrefix + id, runner: id}
		}
	}
	name, ok := strings.CutPrefix(claims.Subject, environment+"-")
	switch {
	case !ok || name == "" || !claims.PlainServiceClient():
		return permit{refusal: reasonNoRole}
	case name == landing && source == sourceBrowser:
		return permit{name: landingBrowser}
	}
	return permit{name: name, memory: name == memorySampler}
}

// refuses is why p may not write res, or empty.
func (p permit) refuses(signal string, res telemetry.Resource) string {
	name := res.Service()
	switch {
	case p.refusal != "":
		return p.refusal
	case name == p.name,
		name == "" && p.runner == "", // a service's own, only without its name
		name == runnerService && p.runner != "" && res.Attributes[runnerIDAttribute] == p.runner,
		p.memory && signal == "metrics" && !slices.ContainsFunc(res.Metrics, func(m string) bool { return !strings.HasPrefix(m, memoryMetrics) }):
		return ""
	}
	return reasonForeignName
}

const (
	// Anyone can make up names, and each one counted is a series kept for good:
	// the first maxReportedSources are counted by name, the rest as otherSource.
	maxReportedSources   = 30
	maxReportedSourceLen = 128
	otherSource          = "other"
	noSource             = "none"
)

// senderReport tells what the rule would refuse. All of it is taken.
type senderReport struct {
	counter metric.Int64Counter
	lines   refusalLog

	mu      sync.Mutex
	sources map[string]bool
}

func newSenderReport() *senderReport {
	counter, _ := otel.Meter("qits-observability").Int64Counter(
		"qits.telemetry.sender.refusals",
		metric.WithDescription("Resources taken from a sender who may not write them, per reason, signal and source; a later release refuses them"),
	)
	return &senderReport{counter: counter, sources: map[string]bool{}}
}

func (s *senderReport) add(ctx context.Context, log *slog.Logger, now time.Time, reason, signal, source, sender string) {
	source = s.bounded(source)
	s.counter.Add(ctx, 1, metric.WithAttributes(
		attribute.String("reason", reason),
		attribute.String("signal", signal),
		attribute.String("source", source),
	))
	attrs := []any{"reason", reason, "signal", signal, "source", source}
	if sender != "" {
		attrs = append(attrs, "sender", sender)
	}
	s.lines.say(log, now, "took telemetry that a later release will refuse", attrs...)
}

func (s *senderReport) bounded(source string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case source == noSource || s.sources[source]:
		return source
	case len(s.sources) >= maxReportedSources || len(source) > maxReportedSourceLen:
		return otherSource
	}
	s.sources[source] = true
	return source
}

// report tells which of the resources, those left after the refused ones, the
// rule would refuse. A request it would refuse whole counts also without any.
func (in *ingest) report(ctx context.Context, from sender, signal string, resources []telemetry.Resource, refused telemetry.Refused) {
	if from.permit == nil {
		return
	}
	add := func(reason, source string) {
		if reason != "" {
			in.senders.add(ctx, in.d.Log, in.now(), reason, signal, source, senderName(from.claims))
		}
	}
	if len(resources) == 0 && refused.Resources == 0 {
		add(from.permit.refusal, noSource)
	}
	for _, res := range resources {
		add(from.permit.refuses(signal, res), res.Source())
	}
}

// senderName is what the log may say of whose token it is: a client's id, of an
// agent or a step only the kind, and never who a person is.
func senderName(claims *auth.Claims) string {
	switch {
	case claims == nil:
		return ""
	case claims.CredentialType != "":
		return "a person"
	case claims.PlainServiceClient() || claims.HasRole(roleTargetRunner):
		return claims.Subject
	case claims.ContextKind != "":
		return claims.ContextKind
	}
	return "a person"
}
