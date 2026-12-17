package rules

import (
	"fmt"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Declared is one parsed rule from .config/qits/observability.yml.
type Declared struct {
	Definition Definition
	Error      string
}

// Parsed is the result of parsing .config/qits/observability.yml.
type Parsed struct {
	Rules    []Declared
	Problems []string
}

// ParseRuleFile parses .config/qits/observability.yml matching Java RuleFileParser.
func ParseRuleFile(text string) Parsed {
	var out Parsed
	if strings.TrimSpace(text) == "" {
		return out
	}
	var root yaml.Node
	if err := yaml.Unmarshal([]byte(text), &root); err != nil {
		out.Problems = append(out.Problems, "observability.yml is not YAML: "+firstLine(err.Error()))
		return out
	}
	if root.Kind == 0 || len(root.Content) == 0 {
		return out
	}
	doc := root.Content[0]
	if doc.Kind == yaml.ScalarNode && doc.Tag == "!!null" {
		return out
	}
	if doc.Kind != yaml.MappingNode {
		out.Problems = append(out.Problems, "observability.yml must be a mapping with a `rules` list")
		return out
	}
	rulesNode := mapGet(doc, "rules")
	if rulesNode == nil || (rulesNode.Kind == yaml.ScalarNode && rulesNode.Tag == "!!null") {
		return out
	}
	if rulesNode.Kind != yaml.SequenceNode {
		out.Problems = append(out.Problems, "`rules` must be a list")
		return out
	}

	seen := map[string]int{}
	duplicated := map[string]bool{}
	for idx, entry := range rulesNode.Content {
		num := idx + 1
		if entry.Kind != yaml.MappingNode {
			out.Problems = append(out.Problems, fmt.Sprintf("rule #%d is not a mapping", num))
			continue
		}
		idPtr := scalarString(mapGet(entry, "id"))
		if idPtr == nil || !reRuleID.MatchString(*idPtr) {
			shown := "none"
			if idPtr != nil {
				shown = "`" + *idPtr + "`"
			}
			out.Problems = append(out.Problems, fmt.Sprintf("rule #%d has no usable id (%s; it must match [a-z0-9-]+)", num, shown))
			continue
		}
		id := *idPtr
		if _, exists := seen[id]; exists {
			duplicated[id] = true
			continue
		}
		seen[id] = len(out.Rules)
		out.Rules = append(out.Rules, parseDeclared(id, entry))
	}
	for id := range duplicated {
		at := seen[id]
		out.Rules[at].Error = fmt.Sprintf("id `%s` is declared more than once", id)
	}
	return out
}

// ParseDeploymentsApplication extracts `application:` from .config/qits/deployments.yml.
func ParseDeploymentsApplication(text string) string {
	if strings.TrimSpace(text) == "" {
		return ""
	}
	var doc map[string]any
	if err := yaml.Unmarshal([]byte(text), &doc); err != nil {
		return ""
	}
	if v, ok := doc["application"]; ok && v != nil {
		return strings.TrimSpace(fmt.Sprint(v))
	}
	return ""
}

func parseDeclared(id string, entry *yaml.Node) Declared {
	var errs []string
	where := map[string]string{}
	if wn := mapGet(entry, "where"); wn != nil && !(wn.Kind == yaml.ScalarNode && wn.Tag == "!!null") {
		if wn.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(wn.Content); i += 2 {
				k := wn.Content[i].Value
				vn := wn.Content[i+1]
				if vn.Kind == yaml.ScalarNode && vn.Tag != "!!null" {
					where[k] = vn.Value
				} else {
					errs = append(errs, "where."+k+" must be a single value")
				}
			}
		} else {
			errs = append(errs, "where must be a mapping of attribute to value")
		}
	}
	warn := scalarFloat(mapGet(entry, "warn"), "warn", &errs)
	crit := scalarFloat(mapGet(entry, "crit"), "crit", &errs)
	def := Definition{
		ID:          id,
		Description: scalarString(mapGet(entry, "description")),
		Metric:      scalarString(mapGet(entry, "metric")),
		Where:       where,
		Aggregation: scalarString(mapGet(entry, "aggregation")),
		Window:      scalarString(mapGet(entry, "window")),
		Warn:        warn,
		Crit:        crit,
		Direction:   scalarString(mapGet(entry, "direction")),
	}
	errStr := ""
	if len(errs) > 0 {
		errStr = errs[0]
	} else {
		errStr = def.Validate()
	}
	return Declared{Definition: def, Error: errStr}
}

func mapGet(m *yaml.Node, key string) *yaml.Node {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

func scalarString(n *yaml.Node) *string {
	if n == nil || n.Kind != yaml.ScalarNode || n.Tag == "!!null" {
		return nil
	}
	v := n.Value
	return &v
}

func scalarFloat(n *yaml.Node, field string, errs *[]string) *float64 {
	if n == nil || (n.Kind == yaml.ScalarNode && n.Tag == "!!null") {
		return nil
	}
	if n.Kind == yaml.ScalarNode {
		if f, err := strconv.ParseFloat(strings.TrimSpace(n.Value), 64); err == nil {
			return &f
		}
	}
	*errs = append(*errs, field+" must be a number")
	return nil
}

func firstLine(s string) string {
	if idx := strings.IndexByte(s, '\n'); idx >= 0 {
		return s[:idx]
	}
	return s
}
