package server

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
	"qits.wohlben.eu/qits-observability-goservice/internal/usage"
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

	// Two services measure containers, and write that under the name of the
	// application in them (nodes-146): qits-system-go their memory, and
	// nodes-control also what they use of processors and disks.
	memorySampler    = usage.FromSystem
	containerSampler = usage.FromNodes
	memoryMetrics    = "container.memory."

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
	// name is the service it writes as.
	name string
	// runner is the id of a target runner, empty for everyone else.
	runner string
	// memory lets it write the container memory of every other service too, and
	// use the processor time and the disk use of their containers.
	memory, use bool
}

// permitOf is what the sender with these checked claims may write; false when
// that is nothing. Workspaces are not its business.
func permitOf(environment string, claims *auth.Claims, source string) (permit, bool) {
	if claims.HasRole(roleTargetRunner) && claims.ContextKind == kindTargetRunner {
		if id, _ := claimsIn(claims.Raw)["context_id"].(string); id != "" {
			return permit{name: targetPrefix + id, runner: id}, true
		}
	}
	name, ok := strings.CutPrefix(claims.Subject, environment+"-")
	switch {
	case !ok || name == "" || !claims.PlainServiceClient():
		return permit{}, false
	case name == landing && source == sourceBrowser:
		return permit{name: landingBrowser}, true
	}
	return permit{name: name, memory: name == memorySampler || name == containerSampler, use: name == containerSampler}, true
}

// allows reports whether p may write res.
func (p permit) allows(signal string, res telemetry.Resource) bool {
	name := res.Service()
	switch {
	case name == p.name,
		name == "" && p.runner == "", // it gets the client's name
		name == runnerService && p.runner != "" && res.Attributes[runnerIDAttribute] == p.runner,
		p.memory && signal == "metrics" && !slices.ContainsFunc(res.Metrics, func(m string) bool { return !p.measures(m) }):
		return true
	}
	return false
}

// measures reports whether p may write the metric m of any container.
func (p permit) measures(m string) bool {
	return p.memory && strings.HasPrefix(m, memoryMetrics) || p.use && (m == usage.CPUMetric || m == usage.DiskMetric)
}

// names tells a sender which service.name it may write.
func (p permit) names() string {
	text := fmt.Sprintf("this token may write only %s=%s", telemetry.ServiceNameAttribute, p.name)
	switch {
	case p.runner != "":
		text += fmt.Sprintf(", and %s with %s=%s", runnerService, runnerIDAttribute, p.runner)
	case p.use:
		text += fmt.Sprintf(", and any other in metrics that all start with %s or are %s or %s", memoryMetrics, usage.CPUMetric, usage.DiskMetric)
	case p.memory:
		text += ", and any other in metrics that all start with " + memoryMetrics
	}
	return text
}

const (
	// Anyone with a token can make up names, and each one counted is a series
	// kept for good: the first maxCountedSources are counted by name, the rest as
	// otherSource.
	maxCountedSources   = 30
	maxCountedSourceLen = 128
	otherSource         = "other"
	noSource            = "none"
)

// senderRefusals counts and logs what is refused to a sender who may not write it.
type senderRefusals struct {
	counter metric.Int64Counter
	lines   refusalLog

	mu      sync.Mutex
	sources map[string]bool
}

func newSenderRefusals() *senderRefusals {
	counter, _ := otel.Meter("qits-observability").Int64Counter(
		"qits.telemetry.sender.refusals",
		metric.WithDescription("Requests and resources refused because their sender may not write them, per reason, signal and source"),
	)
	return &senderRefusals{counter: counter, sources: map[string]bool{}}
}

func (s *senderRefusals) counted(source string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case source == noSource || s.sources[source]:
		return source
	case len(s.sources) >= maxCountedSources || len(source) > maxCountedSourceLen:
		return otherSource
	}
	s.sources[source] = true
	return source
}

// refusedSender counts a refusal and logs it, with the answer the sender gets.
func (in *ingest) refusedSender(ctx context.Context, claims *auth.Claims, reason, signal, source, answer string) {
	source = in.senders.counted(source)
	in.senders.counter.Add(ctx, 1, metric.WithAttributes(
		attribute.String("reason", reason),
		attribute.String("signal", signal),
		attribute.String("source", source),
	))
	attrs := []any{"reason", reason, "signal", signal, "source", source}
	if claims != nil {
		attrs = append(attrs, "sender", senderName(claims))
	}
	in.senders.lines.say(in.d.Log, in.now(), "refused telemetry of a sender who may not write it", append(attrs, "answer", answer)...)
}

// refusing judges the resources of one request of from: refuse one by one, and
// then why, for the answer.
func (in *ingest) refusing(ctx context.Context, from sender, signal string) (refuse func(telemetry.Resource) bool, why func() string) {
	var posing, foreign bool
	refuse = func(res telemetry.Resource) bool {
		switch {
		case telemetry.IsWorkspaceRecord(res.Attributes):
			if !posing {
				in.refused(refusedResources)
			}
			posing = true
		case !from.permit.allows(signal, res):
			foreign = true
			in.refusedSender(ctx, from.claims, reasonForeignName, signal, res.Source(), from.permit.names())
		default:
			return false
		}
		return true
	}
	why = func() string {
		switch {
		case posing && foreign:
			return refusedResources + "; " + from.permit.names()
		case foreign:
			return from.permit.names()
		}
		return refusedResources
	}
	return refuse, why
}

// senderName is what the log may say of whose token it is: a client's id, of an
// step or a desk only the kind, and never who a person is.
func senderName(claims *auth.Claims) string {
	switch {
	case claims.CredentialType != "":
		return "a person"
	case claims.PlainServiceClient() || claims.HasRole(roleTargetRunner):
		return claims.Subject
	case claims.ContextKind != "":
		return claims.ContextKind
	}
	return "a person"
}
