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

	"go.yaml.in/yaml/v3"
)

type metricContract struct {
	typ    string
	labels map[string]bool
}

type dashboard struct {
	UID        string `json:"uid"`
	Title      string `json:"title"`
	Templating struct {
		List []templateVariable `json:"list"`
	} `json:"templating"`
	Panels []panel `json:"panels"`
}

type templateVariable struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	Query      string `json:"query"`
	Definition string `json:"definition"`
	Datasource any    `json:"datasource"`
	Refresh    int    `json:"refresh"`
}

type panel struct {
	Title       string   `json:"title"`
	Description string   `json:"description"`
	GridPos     *gridPos `json:"gridPos"`
	Targets     []target `json:"targets"`
	Panels      []panel  `json:"panels"`
}

type gridPos struct {
	X int `json:"x"`
	Y int `json:"y"`
	W int `json:"w"`
	H int `json:"h"`
}

type target struct {
	Expr         string `json:"expr"`
	LegendFormat string `json:"legendFormat"`
}

type ruleFile struct {
	Groups []struct {
		Name  string      `yaml:"name"`
		Rules []alertRule `yaml:"rules"`
	} `yaml:"groups"`
}

type alertRule struct {
	Alert       string            `yaml:"alert"`
	Expr        string            `yaml:"expr"`
	For         string            `yaml:"for"`
	Labels      map[string]string `yaml:"labels"`
	Annotations map[string]string `yaml:"annotations"`
}

type prometheusConfig struct {
	RuleFiles     []string `yaml:"rule_files"`
	ScrapeConfigs []struct {
		JobName       string `yaml:"job_name"`
		StaticConfigs []struct {
			Targets []string `yaml:"targets"`
		} `yaml:"static_configs"`
	} `yaml:"scrape_configs"`
}

type expressionSource struct {
	name string
	expr string
}

type labelClause struct {
	kind     string
	operator string
	labels   []string
	start    int
	argStart int
	argEnd   int
}

var (
	metricNameRE = regexp.MustCompile(`\bsentinel_[a-zA-Z0-9_]+\b|\bup\b`)
	backtickRE   = regexp.MustCompile("`([^`]+)`")
	selectorRE   = regexp.MustCompile(`(sentinel_[a-zA-Z0-9_]+|up)\{([^}]*)\}`)
	matcherRE    = regexp.MustCompile(`([a-zA-Z_][a-zA-Z0-9_]*)\s*(?:=~|!~|!=|=)`)
	clauseRE     = regexp.MustCompile(`\b(by|without|on|ignoring|group_left|group_right)\s*\(([^)]*)\)`)
	legendRE     = regexp.MustCompile(`\{\{\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*\}\}`)
	labelValueRE = regexp.MustCompile(`^label_values\(\s*(sentinel_[a-zA-Z0-9_]+)\s*,\s*([a-zA-Z_][a-zA-Z0-9_]*)\s*\)$`)
)

var databaseReadGauges = map[string]bool{
	"sentinel_chain_head_block":                  true,
	"sentinel_chain_safe_block":                  true,
	"sentinel_chain_finalized_block":             true,
	"sentinel_chain_verified_block":              true,
	"sentinel_chain_head_timestamp_seconds":      true,
	"sentinel_chain_status":                      true,
	"sentinel_chain_info":                        true,
	"sentinel_ccip_quarantined_logs":             true,
	"sentinel_messages_pending":                  true,
	"sentinel_incidents_open":                    true,
	"sentinel_outbox_pending":                    true,
	"sentinel_outbox_oldest_pending_age_seconds": true,
}

func TestMonitoringContracts(t *testing.T) {
	contracts, err := readMetricContracts(filepath.Join("..", "docs", "spec", "ARCHITECTURE.md"))
	if err != nil {
		t.Fatal(err)
	}
	chainInfo, ok := contracts["sentinel_chain_info"]
	if !ok || chainInfo.typ != "gauge" || !chainInfo.labels["chain"] || !chainInfo.labels["data_source"] {
		t.Fatal("section 16 sentinel_chain_info contract was not parsed completely")
	}

	dashboards, expressions, err := readDashboards("grafana/dashboards", contracts)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateDashboards(dashboards, contracts); err != nil {
		t.Fatal(err)
	}

	rules, err := readRules("prometheus/rules/sentinel.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := validateRules(rules); err != nil {
		t.Fatal(err)
	}
	for _, group := range rules.Groups {
		for _, rule := range group.Rules {
			expressions = append(expressions, expressionSource{name: "rule " + rule.Alert, expr: rule.Expr})
		}
	}
	if err := validatePrometheusConfig("prometheus/prometheus.yml"); err != nil {
		t.Fatal(err)
	}

	for _, source := range expressions {
		if err := validateExpression(source.expr, contracts); err != nil {
			t.Errorf("%s expression %q: %v", source.name, source.expr, err)
		}
	}

	covered := make(map[string]bool)
	for _, source := range expressions {
		for _, match := range metricNameRE.FindAllStringIndex(source.expr, -1) {
			if base, exists := contractMetric(source.expr[match[0]:match[1]], contracts); exists {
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
	if len(missing) != 0 {
		t.Errorf("contract metrics absent from dashboards and reasoned allow-list: %s", strings.Join(missing, ", "))
	}
	for name, reason := range allow {
		if _, exists := contracts[name]; !exists {
			t.Errorf("allow-list names unknown metric %s", name)
		}
		if strings.TrimSpace(reason) == "" {
			t.Errorf("allow-list metric %s has no reason", name)
		}
	}
}

func TestMonitoringValidatorRejectsBrokenFiles(t *testing.T) {
	contracts := map[string]metricContract{
		"sentinel_rpc_retries_total":                 {typ: "counter", labels: labelSet("chain", "method")},
		"sentinel_ccip_events_total":                 {typ: "counter", labels: labelSet("chain", "event", "version")},
		"sentinel_rpc_rate_limit_wait_seconds":       {typ: "histogram", labels: labelSet("chain", "provider")},
		"sentinel_chain_head_block":                  {typ: "gauge", labels: labelSet("chain")},
		"sentinel_outbox_pending":                    {typ: "gauge", labels: labelSet("topic")},
		"sentinel_outbox_oldest_pending_age_seconds": {typ: "gauge", labels: labelSet("topic")},
	}
	tests := []struct {
		name string
		expr string
	}{
		{"misspelled metric", `rate(sentinel_rpc_retry_total{chain="x"}[5m])`},
		{"raw counter", `sentinel_rpc_retries_total`},
		{"histogram drops le", `histogram_quantile(0.5, sum by (chain, provider) (rate(sentinel_rpc_rate_limit_wait_seconds_bucket[5m])))`},
		{"unknown aggregation label", `sum by (chain, provider) (rate(sentinel_rpc_retries_total[5m]))`},
		{"second raw counter occurrence", `sum(rate(sentinel_ccip_events_total[5m])) / sentinel_ccip_events_total`},
		{"database gauge summed", `sum by (topic) (sentinel_outbox_pending)`},
		{"unbalanced expression and unknown label", `sum by (chian) (up{job="sentinel"} == 0`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := validateExpression(test.expr, contracts); err == nil {
				t.Fatalf("validateExpression(%q) unexpectedly succeeded", test.expr)
			}
		})
	}
	if err := validateMetricMentions("sentinel_rpc_retry_total is a retry counter", contracts); err == nil {
		t.Fatal("misspelled metric in description unexpectedly succeeded")
	}
	invalidYAML := []byte("groups:\n  - name: bad\n    rules:\n      - alert: Bad\n        expr: up == 0\n       for: 1m\n")
	var rules ruleFile
	if yaml.Unmarshal(invalidYAML, &rules) == nil {
		t.Fatal("invalid alert-rule YAML unexpectedly succeeded")
	}
}

func TestMonitoringValidatorRejectsDashboardMistakes(t *testing.T) {
	validPanel := panel{Title: "one", Description: "meaning", GridPos: &gridPos{X: 0, Y: 0, W: 12, H: 8}}
	tests := []struct {
		name       string
		dashboards []dashboard
	}{
		{"missing uid", []dashboard{{Title: "One", Panels: []panel{validPanel}}}},
		{"missing title", []dashboard{{UID: "one", Panels: []panel{validPanel}}}},
		{"panel without description", []dashboard{{UID: "one", Title: "One", Panels: []panel{{Title: "one", GridPos: validPanel.GridPos}}}}},
		{"panel without grid position", []dashboard{{UID: "one", Title: "One", Panels: []panel{{Title: "one", Description: "meaning"}}}}},
		{"overlapping panels", []dashboard{{UID: "one", Title: "One", Panels: []panel{validPanel, validPanel}}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := validateDashboardIdentityAndLayout(test.dashboards); err == nil {
				t.Fatal("dashboard validation unexpectedly succeeded")
			}
		})
	}
	duplicate := dashboard{UID: "one", Title: "One", Panels: []panel{validPanel}}
	if err := validateDashboardIdentityAndLayout([]dashboard{duplicate, duplicate}); err == nil {
		t.Fatal("duplicate dashboard uid unexpectedly succeeded")
	}
	var got dashboard
	if json.Unmarshal([]byte(`{"uid":`), &got) == nil {
		t.Fatal("invalid dashboard JSON unexpectedly succeeded")
	}
}

func readMetricContracts(path string) (map[string]metricContract, error) {
	// The caller supplies a repository-relative test fixture path, never user input.
	// #nosec G304
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	contracts := make(map[string]metricContract)
	inSection := false
	inTable := false
	sections := make(map[string]bool)
	for _, line := range strings.Split(string(data), "\n") {
		if line == "## 16. Metrics" || line == "## 30. Protocol metrics" {
			inSection = true
			inTable = false
			sections[line] = true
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
			inTable = false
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
	if !sections["## 16. Metrics"] || !sections["## 30. Protocol metrics"] || len(contracts) == 0 {
		return nil, errors.New("both metric contract tables were not parsed")
	}
	return contracts, nil
}

func parseLabels(cell string) map[string]bool {
	cell = removeParenthesized(cell)
	labels := make(map[string]bool)
	for _, match := range backtickRE.FindAllStringSubmatch(cell, -1) {
		labels[match[1]] = true
	}
	return labels
}

func removeParenthesized(value string) string {
	var result strings.Builder
	depth := 0
	for _, char := range value {
		switch char {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		default:
			if depth == 0 {
				result.WriteRune(char)
			}
		}
	}
	return result.String()
}

func labelSet(labels ...string) map[string]bool {
	result := make(map[string]bool, len(labels))
	for _, label := range labels {
		result[label] = true
	}
	return result
}

func readDashboards(dir string, contracts map[string]metricContract) ([]dashboard, []expressionSource, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		return nil, nil, err
	}
	if len(paths) == 0 {
		return nil, nil, fmt.Errorf("no dashboard JSON files in %s", dir)
	}
	var dashboards []dashboard
	var expressions []expressionSource
	for _, path := range paths {
		// Glob results are constrained to the repository dashboard directory.
		// #nosec G304
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			return nil, nil, readErr
		}
		var dash dashboard
		if err := json.Unmarshal(data, &dash); err != nil {
			return nil, nil, fmt.Errorf("%s: %w", path, err)
		}
		dashboards = append(dashboards, dash)
		walkPanels(dash.Panels, func(item panel) {
			if err == nil {
				err = validateMetricMentions(item.Description, contracts)
			}
			for _, target := range item.Targets {
				if target.Expr != "" {
					expressions = append(expressions, expressionSource{name: dash.Title + " / " + item.Title, expr: target.Expr})
				}
				if err == nil {
					err = validateLegend(target, contracts)
				}
			}
		})
		if err != nil {
			return nil, nil, fmt.Errorf("%s: %w", path, err)
		}
	}
	return dashboards, expressions, nil
}

func validateDashboards(dashboards []dashboard, contracts map[string]metricContract) error {
	if err := validateDashboardIdentityAndLayout(dashboards); err != nil {
		return err
	}
	for _, dash := range dashboards {
		foundChain := false
		foundBanner := false
		for _, variable := range dash.Templating.List {
			if variable.Name != "chain" {
				continue
			}
			foundChain = true
			if variable.Type != "query" || variable.Refresh != 2 || !datasourcePresent(variable.Datasource) || variable.Definition != variable.Query {
				return fmt.Errorf("dashboard %q chain variable must refresh on time-range change and name its datasource and definition", dash.Title)
			}
			match := labelValueRE.FindStringSubmatch(variable.Query)
			if len(match) == 0 || match[1] != "sentinel_chain_head_block" || match[2] != "chain" {
				return fmt.Errorf("dashboard %q chain variable must use label_values(sentinel_chain_head_block, chain)", dash.Title)
			}
			if !contracts[match[1]].labels[match[2]] {
				return fmt.Errorf("dashboard %q variable uses unknown label %s", dash.Title, match[2])
			}
		}
		for _, item := range dash.Panels {
			if item.Title == "Simulated data in view" {
				foundBanner = true
				if item.GridPos == nil || item.GridPos.Y != 0 || len(item.Targets) != 1 || !strings.Contains(item.Targets[0].Expr, "sentinel_chain_info") || !strings.Contains(item.Targets[0].Expr, `data_source="simulated"`) {
					return fmt.Errorf("dashboard %q simulated-data panel is not a top banner", dash.Title)
				}
			}
		}
		if !foundChain || !foundBanner {
			return fmt.Errorf("dashboard %q must have a chain variable and simulated-data banner", dash.Title)
		}
	}
	return nil
}

func datasourcePresent(value any) bool {
	switch typed := value.(type) {
	case string:
		return strings.TrimSpace(typed) != ""
	case map[string]any:
		return len(typed) != 0
	default:
		return false
	}
}

func validateDashboardIdentityAndLayout(dashboards []dashboard) error {
	seen := make(map[string]bool)
	for _, dash := range dashboards {
		if strings.TrimSpace(dash.UID) == "" || strings.TrimSpace(dash.Title) == "" {
			return errors.New("dashboard must have uid and title")
		}
		if seen[dash.UID] {
			return fmt.Errorf("dashboard uid %q is duplicated", dash.UID)
		}
		seen[dash.UID] = true
		var flat []panel
		walkPanels(dash.Panels, func(item panel) { flat = append(flat, item) })
		for index, item := range flat {
			if strings.TrimSpace(item.Description) == "" {
				return fmt.Errorf("dashboard %q panel %q has no description", dash.Title, item.Title)
			}
			if item.GridPos == nil || item.GridPos.W <= 0 || item.GridPos.H <= 0 || item.GridPos.X < 0 || item.GridPos.Y < 0 {
				return fmt.Errorf("dashboard %q panel %q has no valid gridPos", dash.Title, item.Title)
			}
			for prior := 0; prior < index; prior++ {
				if overlaps(*item.GridPos, *flat[prior].GridPos) {
					return fmt.Errorf("dashboard %q panels %q and %q overlap", dash.Title, flat[prior].Title, item.Title)
				}
			}
		}
	}
	return nil
}

func overlaps(left, right gridPos) bool {
	return left.X < right.X+right.W && right.X < left.X+left.W && left.Y < right.Y+right.H && right.Y < left.Y+left.H
}

func walkPanels(panels []panel, visit func(panel)) {
	for _, item := range panels {
		visit(item)
		walkPanels(item.Panels, visit)
	}
}

func readRules(path string) (ruleFile, error) {
	// The caller supplies the fixed repository rule-file path, never user input.
	// #nosec G304
	data, err := os.ReadFile(path)
	if err != nil {
		return ruleFile{}, err
	}
	var rules ruleFile
	if err := yaml.Unmarshal(data, &rules); err != nil {
		return ruleFile{}, fmt.Errorf("parse %s: %w", path, err)
	}
	return rules, nil
}

func validateRules(rules ruleFile) error {
	if len(rules.Groups) == 0 {
		return errors.New("rule file has no groups")
	}
	for _, group := range rules.Groups {
		if group.Name == "" || len(group.Rules) == 0 {
			return errors.New("rule group must have a name and rules")
		}
		for _, rule := range group.Rules {
			if rule.Alert == "" || rule.Expr == "" || rule.For == "" || rule.Labels["severity"] == "" || rule.Annotations["summary"] == "" {
				return fmt.Errorf("rule %q must have alert, expr, for, severity, and summary", rule.Alert)
			}
		}
	}
	return nil
}

func validatePrometheusConfig(path string) error {
	// The caller supplies the fixed repository configuration path, never user input.
	// #nosec G304
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var config prometheusConfig
	if err := yaml.Unmarshal(data, &config); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	foundRules := false
	for _, rulePath := range config.RuleFiles {
		if rulePath == "/etc/prometheus/rules/sentinel.yml" {
			foundRules = true
		}
	}
	foundTarget := false
	for _, scrape := range config.ScrapeConfigs {
		if scrape.JobName != "sentinel" {
			continue
		}
		for _, static := range scrape.StaticConfigs {
			for _, targetName := range static.Targets {
				if targetName == "sentinel:8080" {
					foundTarget = true
				}
			}
		}
	}
	if !foundRules || !foundTarget {
		return errors.New("prometheus.yml must load sentinel rules and scrape sentinel:8080")
	}
	return nil
}

func validateMetricMentions(text string, contracts map[string]metricContract) error {
	for _, name := range metricNameRE.FindAllString(text, -1) {
		if name == "up" {
			continue
		}
		if _, exists := contractMetric(name, contracts); !exists {
			return fmt.Errorf("text names unknown metric %s", name)
		}
	}
	return nil
}

func validateLegend(item target, contracts map[string]metricContract) error {
	labels := expressionLabels(item.Expr, contracts)
	for _, match := range legendRE.FindAllStringSubmatch(item.LegendFormat, -1) {
		if !labels[match[1]] && match[1] != "instance" {
			return fmt.Errorf("legend names label %s absent from expression %q", match[1], item.Expr)
		}
	}
	return nil
}

func expressionLabels(expr string, contracts map[string]metricContract) map[string]bool {
	labels := map[string]bool{"job": true, "instance": true}
	for _, match := range metricNameRE.FindAllString(expr, -1) {
		if base, ok := contractMetric(match, contracts); ok {
			for label := range contracts[base].labels {
				labels[label] = true
			}
		}
	}
	return labels
}

func validateExpression(expr string, contracts map[string]metricContract) error {
	if err := validateDelimiters(expr); err != nil {
		return err
	}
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
				return fmt.Errorf("metric %s has no label %s", match[1], label[1])
			}
		}
	}

	clauses, err := parseLabelClauses(expr)
	if err != nil {
		return err
	}
	if err := validateClauseLabels(expr, clauses, contracts); err != nil {
		return err
	}

	for _, location := range metricNameRE.FindAllStringIndex(expr, -1) {
		name := expr[location[0]:location[1]]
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
			if name != base || !insideFunctionAt(expr, location[0], "rate", "increase") {
				return fmt.Errorf("counter %s must be queried through rate or increase", base)
			}
		case "gauge":
			if name != base {
				return fmt.Errorf("gauge %s cannot use histogram suffix", base)
			}
			if insideFunctionAt(expr, location[0], "rate", "increase") {
				return fmt.Errorf("gauge %s cannot be queried through rate or increase", base)
			}
			if databaseReadGauges[base] && (insideFunctionAt(expr, location[0], "sum") || summedByAggregation(location[0], clauses)) {
				return fmt.Errorf("database-read gauge %s must not be summed across processes", base)
			}
		case "histogram":
			if name != base+"_bucket" {
				return fmt.Errorf("histogram %s must use its _bucket series", base)
			}
			if !insideFunctionAt(expr, location[0], "rate") || !insideFunctionAt(expr, location[0], "histogram_quantile") {
				return fmt.Errorf("histogram %s must use histogram_quantile over rate of buckets", base)
			}
			if !histogramKeepsLE(location[0], clauses) {
				return fmt.Errorf("histogram %s aggregation must keep le", base)
			}
		default:
			return fmt.Errorf("metric %s has unsupported contract type %q", base, contract.typ)
		}
	}
	return nil
}

func validateDelimiters(expr string) error {
	pairs := map[byte]byte{')': '(', ']': '[', '}': '{'}
	var stack []byte
	inString := false
	escaped := false
	for index := 0; index < len(expr); index++ {
		char := expr[index]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch char {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}
		if char == '"' {
			inString = true
			continue
		}
		switch char {
		case '(', '[', '{':
			stack = append(stack, char)
		case ')', ']', '}':
			if len(stack) == 0 || stack[len(stack)-1] != pairs[char] {
				return fmt.Errorf("unbalanced delimiter at byte %d", index)
			}
			stack = stack[:len(stack)-1]
		}
	}
	if inString || len(stack) != 0 {
		return errors.New("unbalanced expression")
	}
	return nil
}

func parseLabelClauses(expr string) ([]labelClause, error) {
	var clauses []labelClause
	for _, location := range clauseRE.FindAllStringSubmatchIndex(expr, -1) {
		kind := expr[location[2]:location[3]]
		labels := splitLabels(expr[location[4]:location[5]])
		clause := labelClause{kind: kind, operator: precedingWord(expr, location[0]), labels: labels, start: location[0], argStart: -1, argEnd: -1}
		if kind == "by" || kind == "without" {
			open := skipSpace(expr, location[1])
			if open >= len(expr) || expr[open] != '(' {
				return nil, fmt.Errorf("%s clause has no aggregation argument", kind)
			}
			clause.argStart = open
			clause.argEnd = matchingParen(expr, open)
			if clause.argEnd < 0 {
				return nil, fmt.Errorf("%s clause has unbalanced aggregation argument", kind)
			}
		}
		clauses = append(clauses, clause)
	}
	return clauses, nil
}

func precedingWord(value string, before int) string {
	end := before
	for end > 0 && (value[end-1] == ' ' || value[end-1] == '\t' || value[end-1] == '\n') {
		end--
	}
	start := end
	for start > 0 && ((value[start-1] >= 'a' && value[start-1] <= 'z') || (value[start-1] >= 'A' && value[start-1] <= 'Z') || value[start-1] == '_') {
		start--
	}
	return value[start:end]
}

func splitLabels(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	parts := strings.Split(value, ",")
	labels := make([]string, 0, len(parts))
	for _, part := range parts {
		labels = append(labels, strings.TrimSpace(part))
	}
	return labels
}

func validateClauseLabels(expr string, clauses []labelClause, contracts map[string]metricContract) error {
	for _, clause := range clauses {
		metricText := expr
		if clause.argStart >= 0 {
			metricText = expr[clause.argStart:clause.argEnd]
		}
		allowed := expressionLabels(metricText, contracts)
		if strings.Contains(metricText, "_bucket") {
			allowed["le"] = true
		}
		for _, label := range clause.labels {
			if label == "" || (allowed[label] && (clause.kind != "by" && clause.kind != "without" || label != "instance" && label != "job")) {
				continue
			}
			if (clause.kind == "on" || clause.kind == "ignoring" || clause.kind == "group_left" || clause.kind == "group_right") && (label == "instance" || label == "job") {
				continue
			}
			return fmt.Errorf("%s clause uses label %s absent from its metrics", clause.kind, label)
		}
	}
	return nil
}

func histogramKeepsLE(metricAt int, clauses []labelClause) bool {
	for _, clause := range clauses {
		if clause.kind == "by" && clause.argStart < metricAt && metricAt < clause.argEnd {
			for _, label := range clause.labels {
				if label == "le" {
					return true
				}
			}
		}
	}
	return false
}

func summedByAggregation(metricAt int, clauses []labelClause) bool {
	for _, clause := range clauses {
		if clause.operator == "sum" && clause.argStart < metricAt && metricAt < clause.argEnd {
			return true
		}
	}
	return false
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

func insideFunctionAt(expr string, metricAt int, functions ...string) bool {
	for _, function := range functions {
		searchFrom := 0
		for {
			at := strings.Index(expr[searchFrom:], function+"(")
			if at < 0 {
				break
			}
			at += searchFrom
			open := at + len(function)
			end := matchingParen(expr, open)
			if at < metricAt && metricAt < end {
				return true
			}
			searchFrom = open + 1
		}
	}
	return false
}

func matchingParen(value string, open int) int {
	depth := 0
	inString := false
	for index := open; index < len(value); index++ {
		if value[index] == '"' && (index == 0 || value[index-1] != '\\') {
			inString = !inString
			continue
		}
		if inString {
			continue
		}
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

func skipSpace(value string, start int) int {
	for start < len(value) && (value[start] == ' ' || value[start] == '\t' || value[start] == '\n') {
		start++
	}
	return start
}
