package contracts_test

import (
	"testing"

	"qits.wohlben.eu/qits-integrations-golib/entitydocs"
	"qits.wohlben.eu/qits-integrations-golib/pgtest"
)

var entityDocs = entitydocs.Options{
	Units: []entitydocs.Unit{{Name: "observability", Schema: "migrations"}},
	Tables: map[string]entitydocs.Marking{
		"container_usage": entitydocs.Domain(
			"getContainerUsage",
		),
		"node_usage": entitydocs.Domain(
			"getContainerUsage",
		),
		"error_issue": entitydocs.Domain(
			"dismissErrorIssue", "getErrorIssue", "listErrorIssues",
		),
		"error_issue_hour": entitydocs.Domain(
			"getErrorIssue",
		),
		"memory_daily": entitydocs.Domain(
			"getMemoryReport",
		),
		"metric_rule": entitydocs.Domain(
			"getMetricRule", "listMetricRules",
		),
		"metric_rule_pending_release": entitydocs.Technical(
			"Release-listener queue holding the newest SoftwareRelease per repository seen during a catch-up, loaded once the consumer reaches the head of the log.",
		),
		"metric_rule_point": entitydocs.Technical(
			"Raw metric history evaluated by metric rules; readers see it only aggregated in getMetricRule points.",
		),
		"metric_rule_source": entitydocs.Technical(
			"The newest release loaded per repository, by which the release listener skips an older one; readers see its rules in listMetricRules.",
		),
		"metric_rule_transition": entitydocs.Domain(
			"getMetricRule",
		),
		"repository_name": entitydocs.Technical(
			"The present name of each renamed repository, from the git host's RepositoryRenamed, by which the names on the metric rules are corrected; readers see it in listMetricRules.",
		),
		"telemetry_ring_state": entitydocs.Domain(
			"getTelemetryStore", "listTelemetrySources",
		),
		"telemetry_spans": entitydocs.Domain(
			"getTelemetryTrace", "listSlowSpans", "listTelemetryErrors",
			"listTelemetrySources", "listTelemetryTraces", "searchTelemetryRecords",
		),
		"telemetry_logs": entitydocs.Domain(
			"getTelemetryTrace", "listTelemetryErrors", "listTelemetrySources",
			"searchTelemetryLogs", "searchTelemetryRecords",
		),
		"telemetry_metric_declarations": entitydocs.Domain(
			"getTelemetryStore", "listTelemetryMetricSeries", "listTelemetryMetrics",
			"searchTelemetryRecords",
		),
		"telemetry_metrics": entitydocs.Domain(
			"listTelemetryMetricSeries", "listTelemetryMetrics",
			"listTelemetrySources", "searchTelemetryRecords",
		),
	},
}

// TestEntityDiagram keeps docs/database/observability.md current.
func TestEntityDiagram(t *testing.T) {
	o := entityDocs
	o.DSN = pgtest.DSN(t)
	entitydocs.CheckDiagrams(t, o)
}

// TestEntityExposure keeps docs/entities.json current and every table marked.
func TestEntityExposure(t *testing.T) {
	o := entityDocs
	o.DSN = pgtest.DSN(t)
	entitydocs.CheckExposure(t, o)
}
