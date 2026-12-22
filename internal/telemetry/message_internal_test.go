package telemetry

import (
	"strings"
	"testing"
)

func TestFirstMessage(t *testing.T) {
	span := func(name, status string) []StoredSpan { return []StoredSpan{{Name: name, StatusMessage: status}} }
	for want, got := range map[string]string{
		"GET /x: broke":                firstMessage(span("GET /x", "broke\nat y"), []StoredLog{{Body: "log"}}),
		"GET /x":                       firstMessage(span("GET /x", ""), nil),
		"log":                          firstMessage(nil, []StoredLog{{Body: "\nlog\nmore"}}),
		"":                             firstMessage(nil, nil),
		strings.Repeat("ä", 300) + "…": firstMessage(nil, []StoredLog{{Body: strings.Repeat("ä", 400)}}),
	} {
		if got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
}
