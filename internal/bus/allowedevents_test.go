package bus

import (
	"testing"

	"qits.wohlben.eu/qits-eventstream-golib/eventrule"
	"qits.wohlben.eu/qits-observability-goservice/internal/issues"
	"qits.wohlben.eu/qits-observability-goservice/internal/rules"
)

// Every event of this service, and who acts on it (qits-5566). "The web app" reads the page that shows it
// again; every one can also be waited for with `qits wait --event`.
func TestWhatMayGoOnQitsEvents(t *testing.T) {
	eventrule.Check(t, eventKeep, map[string]eventrule.Event{
		issues.EventErrorIssueOpened:    {Kind: eventrule.Request, ActedOnBy: "qits-projects, which tells the desk of a new error"},
		issues.EventErrorIssueRegressed: {Kind: eventrule.Request, ActedOnBy: "no code, and it stays (qits-5603): only it tells whoever waits on whether a fix held that the error is back"},
		rules.EventRuleStateChanged: {Kind: eventrule.Outcome, ActedOnBy: "the web app, which shows a person that a rule went off or is well again",
			States: eventrule.ValuesOf(t, "../apigen", "MetricRuleState")},
	})
}
