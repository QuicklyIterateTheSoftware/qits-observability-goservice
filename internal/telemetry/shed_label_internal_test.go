package telemetry

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
)

type countedShed struct {
	noop.Int64Counter
	bySource map[string]int64
}

func (c *countedShed) Add(_ context.Context, n int64, opts ...metric.AddOption) {
	set := metric.NewAddConfig(opts).Attributes()
	source, _ := set.Value("source")
	c.bySource[source.AsString()] += n
}

func TestTheShedMetricDoesNotNameAWorkspace(t *testing.T) {
	counter := &countedShed{bySource: map[string]int64{}}
	s := NewLoadShedder(1, nil, nil)
	s.shedCounter = counter
	log := func(id string) StoredLog {
		return StoredLog{SeverityNumber: SeverityError, ResourceAttributes: map[string]string{ServiceNameAttribute: "svc", WorkspaceAttribute: id,
			ProjectIDAttribute: "00000000-0000-4000-8000-0000000000a1", ProjectAttribute: "proj", RepositoryNameAttribute: "repo"}}
	}
	service := StoredLog{ResourceAttributes: map[string]string{ServiceNameAttribute: "svc"}}
	logs := []StoredLog{service, service}
	for range WorkspaceRecordsPerMinute + 1 {
		logs = append(logs, log("ws-1"), log("ws-2"))
	}
	_, shed := s.FilterLogs(context.Background(), logs)
	if len(shed) != 3 {
		t.Errorf("each workspace has its own limit: %v", shed)
	}
	if len(counter.bySource) != 2 || counter.bySource[WorkspaceKey] != 2 || counter.bySource["_service/svc"] != 1 {
		t.Errorf("shed metric = %v", counter.bySource)
	}
}
