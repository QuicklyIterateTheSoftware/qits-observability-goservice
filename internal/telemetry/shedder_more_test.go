package telemetry_test

import (
	"context"
	"testing"
	"time"

	"qits.wohlben.eu/qits-observability-goservice/internal/telemetry"
)

func TestLoadShedderEdges(t *testing.T) {
	ctx := context.Background()

	var nilShedder *telemetry.LoadShedder
	if nilShedder.LimitFor("x") != 0 {
		t.Error("a nil shedder has no limit")
	}
	logs := []telemetry.StoredLog{makeServiceLog("svc", "b", 9, "INFO", 1)}
	if kept, shed := nilShedder.FilterLogs(ctx, logs); len(kept) != 1 || shed != nil {
		t.Errorf("a nil shedder keeps everything: %v %v", kept, shed)
	}
	if kept, shed := nilShedder.FilterSpans(ctx, []telemetry.StoredSpan{{}}); len(kept) != 1 || shed != nil {
		t.Errorf("a nil shedder keeps every span: %v %v", kept, shed)
	}
	nilShedder.Reset()

	// A real clock by default, non-positive overrides are ignored, and a zero limit never sheds.
	s := telemetry.NewLoadShedder(0, map[string]int{"_service/off": 0, "_service/on": 1}, nil)
	if s.LimitFor("_service/off") != 0 || s.LimitFor("_service/on") != 1 || s.LimitFor("_service/other") != 0 {
		t.Errorf("limits: off=%d on=%d other=%d", s.LimitFor("_service/off"), s.LimitFor("_service/on"), s.LimitFor("_service/other"))
	}
	if kept, shed := s.FilterLogs(ctx, nil); kept != nil || shed != nil {
		t.Error("an empty batch is returned as is")
	}
	if kept, shed := s.FilterSpans(ctx, nil); kept != nil || shed != nil {
		t.Error("an empty span batch is returned as is")
	}
	many := []telemetry.StoredLog{}
	for i := 0; i < 5; i++ {
		many = append(many, makeServiceLog("other", "b", 9, "INFO", 1))
	}
	if kept, _ := s.FilterLogs(ctx, many); len(kept) != 5 {
		t.Errorf("unlimited source shed: kept %d", len(kept))
	}

	// Spans over the limit are shed unless they are errors; a clock before 1970 still buckets.
	before1970 := time.Unix(-30, 0)
	sp := telemetry.NewLoadShedder(1, nil, func() time.Time { return before1970 })
	res := map[string]string{"service.name": "svc"}
	errSpan := telemetry.StoredSpan{Status: "ERROR", ResourceAttributes: res}
	ok := telemetry.StoredSpan{Status: "UNSET", ResourceAttributes: res}
	kept, shed := sp.FilterSpans(ctx, []telemetry.StoredSpan{ok, ok, errSpan})
	if len(kept) != 2 || shed[telemetry.Source{Key: "_service/svc"}] != 1 {
		t.Errorf("kept %d shed %v", len(kept), shed)
	}
	sp.Reset()
	if kept, _ := sp.FilterSpans(ctx, []telemetry.StoredSpan{ok}); len(kept) != 1 {
		t.Error("Reset clears the windows")
	}
}
