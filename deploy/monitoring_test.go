package deploy

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

type metricContract struct {
	typ    string
	labels map[string]bool
}

type dashboard struct {
	UID    string  `json:"uid"`
	Title  string  `json:"title"`
	Panels []panel `json:"panels"`
}

type panel struct {
	Title       string `json:"title"`
	Description string `json:"description"`
	Targets     []struct {
		Expr string `json:"expr"`
	} `json:"targets"`
	Panels []panel `json:"panels"`
}

var (
	metricNameRE = regexp.MustCompile(`\bsentinel_[a-zA-Z0-9_]+\b|\bup\b`)
	backtickRE   = regexp.MustCompile("`([^`]+)`")
	selectorRE   = regexp.MustCompile(`(sentinel_[a-zA-Z0-9_]+|up)\{([^}]*)\}`)
	matcherRE    = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:=~|!~|!=|=)`)
)

func TestMonitoringContracts(t *testing.T) {
	contracts, err := readMetricContracts(filepath.Join("..", "docs", "spec", "ARCHITECTURE.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(contracts) != 73 {
		t.Fatalf("parsed %d metrics from sections 16 and 30, want 73", len(contracts))
	}
	if !contracts["sentinel_rpc_requests_total"].labels["provider"] || contracts["sentinel_rpc_requests_total"].typ != "counter" {
		t.Fatal("section 16 RPC metric contract was not parsed completely")
	}
	if !contracts["sentinel_message_execution_latency_seconds"].labels["version"] || contracts["sentinel_message_execution_latency_seconds"].typ != "histogram" {
		t.Fatal("section 30 latency metric contract was not parsed completely")
	}

	dashboards, expressions, err := readDashboards("grafana/dashboards")
	if err != nil {
		t.Fatal(err)
	}
	if err := validateDashboardIdentity(dashboards); err != nil {
		t.Fatal(err)
	}

	ruleExpressions, err := readRuleExpressions("prometheus/rules/sentinel.yml")
	if err != nil {
		t.Fatal(err)
	}
	for source, exprs := range map[string][]string{"dashboards": expressions, "rules": ruleExpressions} {
		for _, expr := range exprs {
			if err := validateExpression(expr, contracts); err != nil {
				t.Errorf("%s expression %q: %v", source, expr, err)
			}
		}
	}

	covered := make(map[string]bool)
	for _, expr := range expressions {
		for _, name := range metricNameRE.FindAllString(expr, -1) {
			if base, ok := contractMetric(name, contracts); ok {
				covered[base] = true
			}
		}
	}
	allow := map[string]string{}
	var missing []string
	for name := range contracts {
		if !covered[name] && allow[name] == "" {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("contract metrics absent from dashboards and reasoned allow-list: %s", strings.Join(missing, ", "))
	}
	for name, reason := range allow {
		if contracts[name].typ == "" {
			t.Errorf("allow-list names unknown metric %s", name)
		}
		if strings.TrimSpace(reason) == "" {
			t.Errorf("allow-list metric %s has no reason", name)
		}
	}
}

func TestMonitoringValidatorRejectsBadInputs(t *testing.T) {
	contracts := map[string]metricContract{
		"sentinel_counter_total":    {typ: "counter", labels: labelSet("chain")},
		"sentinel_gauge":            {typ: "gauge", labels: labelSet("chain")},
		"sentinel_duration_seconds": {typ: "histogram", labels: labelSet("chain")},
	}
	tests := []struct {
		name string
		expr string
	}{
		{"unknown metric", `rate(sentinel_missing_total[5m])`},
		{"unknown label", `sentinel_gauge{provider="x"}`},
		{"counter as gauge", `sentinel_counter_total`},
		{"gauge as counter", `rate(sentinel_gauge[5m])`},
		{"histogram as gauge", `sentinel_duration_seconds`},
		{"histogram count as counter", `rate(sentinel_duration_seconds_count[5m])`},
		{"histogram bucket without quantile", `rate(sentinel_duration_seconds_bucket[5m])`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := validateExpression(test.expr, contracts); err == nil {
				t.Fatalf("validateExpression(%q) unexpectedly succeeded", test.expr)
			}
		})
	}

	valid := dashboard{UID: "one", Title: "One", Panels: []panel{{Title: "panel", Description: "metric meaning"}}}
	dashboardTests := []struct {
		name       string
		dashboards []dashboard
	}{
		{"missing uid", []dashboard{{Title: "One", Panels: valid.Panels}}},
		{"missing title", []dashboard{{UID: "one", Panels: valid.Panels}}},
		{"duplicate uid", []dashboard{valid, valid}},
		{"panel without description", []dashboard{{UID: "one", Title: "One", Panels: []panel{{Title: "panel"}}}}},
	}
	for _, test := range dashboardTests {
		t.Run(test.name, func(t *testing.T) {
			if err := validateDashboardIdentity(test.dashboards); err == nil {
				t.Fatal("dashboard validation unexpectedly succeeded")
			}
		})
	}
	t.Run("invalid json", func(t *testing.T) {
		var got dashboard
		if json.Unmarshal([]byte(`{"uid":`), &got) == nil {
			t.Fatal("invalid JSON unexpectedly succeeded")
		}
	})
}

func readMetricContracts(path string) (map[string]metricContract, error) {
	// The caller supplies a repository-relative test fixture path, never user input.
	// #nosec G304
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(string(data), "\n")
	contracts := make(map[string]metricContract)
	inSection := false
	inTable := false
	for _, line := range lines {
		if line == "## 16. Metrics" || line == "## 30. Protocol metrics" {
			inSection = true
			inTable = false
			continue
		}
		if inSection && strings.HasPrefix(line, "## ") {
			inSection = false
		}
		if !inSection {
			continue
		}
		if strings.HasPrefix(line, "| Metric | Type | Labels |") {
			inTable = true
			continue
		}
		if !inTable || strings.HasPrefix(line, "|---") {
			continue
		}
		if !strings.HasPrefix(line, "|") {
			if inTable {
				inTable = false
			}
			continue
		}
		cells := strings.Split(line, "|")
		if len(cells) < 5 {
			return nil, fmt.Errorf("malformed metric table row: %s", line)
		}
		typ := strings.Fields(strings.TrimSpace(cells[2]))
		if len(typ) == 0 {
			return nil, fmt.Errorf("metric row has no type: %s", line)
		}
		labels := parseLabels(cells[3])
		for _, match := range backtickRE.FindAllStringSubmatch(cells[1], -1) {
			for _, name := range strings.Split(match[1], ",") {
				name = strings.TrimSpace(name)
				if strings.HasPrefix(name, "sentinel_") {
					contracts[name] = metricContract{typ: typ[0], labels: labels}
				}
			}
		}
	}
	if len(contracts) == 0 {
		return nil, errors.New("no metric contracts parsed")
	}
	return contracts, nil
}

func parseLabels(cell string) map[string]bool {
	if index := strings.Index(cell, "("); index >= 0 {
		cell = cell[:index]
	}
	labels := make(map[string]bool)
	for _, match := range backtickRE.FindAllStringSubmatch(cell, -1) {
		labels[match[1]] = true
	}
	return labels
}

func labelSet(labels ...string) map[string]bool {
	result := make(map[string]bool, len(labels))
	for _, label := range labels {
		result[label] = true
	}
	return result
}

func readDashboards(dir string) ([]dashboard, []string, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, nil, err
	}
	if len(paths) == 0 {
		return nil, nil, fmt.Errorf("no dashboard JSON files in %s", dir)
	}
	var dashboards []dashboard
	var expressions []string
	for _, path := range paths {
		// Glob results are constrained to the repository dashboard directory.
		// #nosec G304
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, nil, err
		}
		var dash dashboard
		if err := json.Unmarshal(data, &dash); err != nil {
			return nil, nil, fmt.Errorf("%s: %w", path, err)
		}
		dashboards = append(dashboards, dash)
		walkPanels(dash.Panels, func(item panel) {
			for _, target := range item.Targets {
				if target.Expr != "" {
					expressions = append(expressions, target.Expr)
				}
			}
		})
	}
	return dashboards, expressions, nil
}

func validateDashboardIdentity(dashboards []dashboard) error {
	seen := make(map[string]bool)
	for _, dash := range dashboards {
		if strings.TrimSpace(dash.UID) == "" || strings.TrimSpace(dash.Title) == "" {
			return fmt.Errorf("dashboard must have uid and title")
		}
		if seen[dash.UID] {
			return fmt.Errorf("dashboard uid %q is duplicated", dash.UID)
		}
		seen[dash.UID] = true
		var panelErr error
		walkPanels(dash.Panels, func(item panel) {
			if panelErr == nil && strings.TrimSpace(item.Description) == "" {
				panelErr = fmt.Errorf("dashboard %q panel %q has no description", dash.Title, item.Title)
			}
		})
		if panelErr != nil {
			return panelErr
		}
	}
	return nil
}

func walkPanels(panels []panel, visit func(panel)) {
	for _, item := range panels {
		visit(item)
		walkPanels(item.Panels, visit)
	}
}

func readRuleExpressions(path string) ([]string, error) {
	// The caller supplies the fixed repository rule-file path, never user input.
	// #nosec G304
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var expressions []string
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "expr:") {
			expressions = append(expressions, strings.TrimSpace(strings.TrimPrefix(trimmed, "expr:")))
		}
	}
	if len(expressions) == 0 {
		return nil, fmt.Errorf("no rule expressions in %s", path)
	}
	return expressions, nil
}

func validateExpression(expr string, contracts map[string]metricContract) error {
	for _, match := range selectorRE.FindAllStringSubmatch(expr, -1) {
		base, ok := contractMetric(match[1], contracts)
		if !ok && match[1] != "up" {
			return fmt.Errorf("unknown metric %s", match[1])
		}
		allowed := map[string]bool{"job": match[1] == "up", "instance": match[1] == "up"}
		if ok {
			for label := range contracts[base].labels {
				allowed[label] = true
			}
			if strings.HasSuffix(match[1], "_bucket") {
				allowed["le"] = true
			}
		}
		for _, label := range matcherRE.FindAllStringSubmatch(match[2], -1) {
			if !allowed[label[1]] {
				return fmt.Errorf("metric %s has no label %s", base, label[1])
			}
		}
	}

	for _, name := range metricNameRE.FindAllString(expr, -1) {
		base, ok := contractMetric(name, contracts)
		if !ok {
			if name == "up" {
				continue
			}
			return fmt.Errorf("unknown metric %s", name)
		}
		contract := contracts[base]
		switch contract.typ {
		case "counter":
			if name != base || !insideFunction(expr, name, "rate", "increase") {
				return fmt.Errorf("counter %s must be queried through rate or increase", base)
			}
		case "gauge":
			if name != base {
				return fmt.Errorf("gauge %s cannot use histogram suffix", base)
			}
			if insideFunction(expr, name, "rate", "increase") {
				return fmt.Errorf("gauge %s cannot be queried through rate or increase", base)
			}
		case "histogram":
			if name != base+"_bucket" {
				return fmt.Errorf("histogram %s must use its _bucket series", base)
			}
			if !insideFunction(expr, name, "rate") || !strings.Contains(expr, "histogram_quantile(") {
				return fmt.Errorf("histogram %s must use histogram_quantile over rate of buckets", base)
			}
		default:
			return fmt.Errorf("metric %s has unsupported contract type %q", base, contract.typ)
		}
	}
	return nil
}

func contractMetric(name string, contracts map[string]metricContract) (string, bool) {
	if _, ok := contracts[name]; ok {
		return name, true
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		if strings.HasSuffix(name, suffix) {
			base := strings.TrimSuffix(name, suffix)
			_, ok := contracts[base]
			return base, ok
		}
	}
	return "", false
}

func insideFunction(expr, metric string, functions ...string) bool {
	metricAt := strings.Index(expr, metric)
	if metricAt < 0 {
		return false
	}
	for _, function := range functions {
		searchFrom := 0
		for {
			at := strings.Index(expr[searchFrom:], function+"(")
			if at < 0 {
				break
			}
			at += searchFrom
			end := matchingParen(expr, at+len(function))
			if end > metricAt && at < metricAt {
				return true
			}
			searchFrom = at + len(function) + 1
		}
	}
	return false
}

func matchingParen(value string, open int) int {
	depth := 0
	for index := open; index < len(value); index++ {
		switch value[index] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return index
			}
		}
	}
	return -1
}
