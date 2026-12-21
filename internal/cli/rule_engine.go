package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/stellar-optics/stellar-prism/pkg/rules"
	"github.com/stellar-optics/stellar-prism/pkg/sink"
	"github.com/stellar-optics/stellar-prism/pkg/stream"
)

// AlertSink is the interface implemented by alert notification destinations (e.g. Telegram, PagerDuty).
type AlertSink interface {
	Dispatch(ctx context.Context, alert sink.AlertNotification) error
	DispatchAsync(alert sink.AlertNotification) bool
	Close() error
}

// AlertRule pairs a filter expression with alert metadata such as name and severity.
type AlertRule struct {
	Name        string
	Expression  string
	Filter      stream.ExpressionFilter
	Severity    string
	Description string
}

// ruleEngine wraps compiled stream.ExpressionFilter predicates, optional alert
// dispatchers, and CEP sliding-window state.
type ruleEngine struct {
	filters    []stream.ExpressionFilter
	alertRules []AlertRule
	alertSinks []AlertSink
}

// NewRuleEngine builds an engine from already-compiled expressions. A nil or
// empty input yields an engine that passes every event through.
func NewRuleEngine(filters ...stream.ExpressionFilter) *ruleEngine {
	return &ruleEngine{
		filters: append([]stream.ExpressionFilter(nil), filters...),
	}
}

// AddAlertSink registers an alert notification destination (e.g. Telegram or PagerDuty).
func (e *ruleEngine) AddAlertSink(s AlertSink) {
	if s != nil {
		e.alertSinks = append(e.alertSinks, s)
	}
}

// AddAlertRule registers a named rule with specific severity for alert dispatching.
func (e *ruleEngine) AddAlertRule(rule AlertRule) error {
	if rule.Filter == nil && rule.Expression != "" {
		f, err := stream.CompileExpression(rule.Expression)
		if err != nil {
			return fmt.Errorf("compiling alert rule %q: %w", rule.Name, err)
		}
		rule.Filter = f
	}
	if rule.Severity == "" {
		rule.Severity = "info"
	}
	e.alertRules = append(e.alertRules, rule)
	return nil
}

// Match returns true when the record satisfies every compiled rule. A record
// that any rule rejects is dropped; a rule that errors on a particular record
// rejects it and reports the underlying reason through the returned error.
func (e *ruleEngine) Match(record stream.Record) (bool, error) {
	if len(e.filters) == 0 {
		return true, nil
	}
	for _, f := range e.filters {
		if f == nil {
			continue
		}
		ok, err := f.Match(record)
		if err != nil {
			return false, fmt.Errorf("rule %q: %w", f.Expression(), err)
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// EvaluateAndAlert tests the record against all registered alert rules and dispatches
// alerts asynchronously to all configured sinks for any matching rules.
func (e *ruleEngine) EvaluateAndAlert(ctx context.Context, record stream.Record) []sink.AlertNotification {
	if len(e.alertRules) == 0 || len(e.alertSinks) == 0 {
		return nil
	}

	var triggered []sink.AlertNotification

	for _, r := range e.alertRules {
		if r.Filter == nil {
			continue
		}
		matched, err := r.Filter.Match(record)
		if err == nil && matched {
			alert := sink.AlertNotification{
				RuleName:  r.Name,
				Severity:  r.Severity,
				LedgerSeq: record.Sequence,
				Timestamp: record.Time,
				Message:   r.Description,
			}
			if alert.Message == "" {
				alert.Message = fmt.Sprintf("Rule %q triggered", r.Name)
			}
			if !record.Time.IsZero() {
				alert.Timestamp = record.Time
			} else {
				alert.Timestamp = time.Now()
			}
			if record.Event != nil {
				alert.TxHash = record.Event.TxHash
				alert.ContractID = record.Event.ContractID
				alert.EventIndex = record.Event.EventIndex
			}

			triggered = append(triggered, alert)

			// Non-blocking dispatch to all sinks
			for _, s := range e.alertSinks {
				s.DispatchAsync(alert)
			}
		}
	}

	return triggered
}

// Expressions returns the source expressions this engine was built from, in
// the order they were given to NewRuleEngine.
func (e *ruleEngine) Expressions() []string {
	out := make([]string, len(e.filters))
	for i, f := range e.filters {
		if f == nil {
			out[i] = ""
			continue
		}
		out[i] = f.Expression()
	}
	return out
}

// CompileRules parses each expression once and returns an engine holding the
// compiled filters. CEP expressions are compiled as stateful sliding windows.
func CompileRules(exprs ...string) (*ruleEngine, error) {
	return CompileRulesWithOptions(rules.Options{}, exprs...)
}

// CompileRulesWithOptions compiles expressions and applies options to any CEP
// rules in the input.
func CompileRulesWithOptions(options rules.Options, exprs ...string) (*ruleEngine, error) {
	if len(exprs) == 0 {
		return NewRuleEngine(), nil
	}
	compiled := make([]stream.ExpressionFilter, 0, len(exprs))
	for _, expr := range exprs {
		expr = strings.TrimSpace(expr)
		if expr == "" {
			continue
		}
		var (
			f   stream.ExpressionFilter
			err error
		)
		if rules.IsCEPExpression(expr) {
			f, err = rules.Compile(expr, options)
		} else {
			f, err = stream.CompileExpression(expr)
		}
		if err != nil {
			return nil, err
		}
		compiled = append(compiled, f)
	}
	return NewRuleEngine(compiled...), nil
}

type Rule struct {
	Name      string
	Condition string
	Action    RuleAction
}

type RuleAction struct {
	Type    string
	URL     string
	Webhook string
	Slack   string
}

type RuleMatch struct {
	Rule   Rule
	Record stream.Record
}

type RulesEngine struct {
	rules  []Rule
	bound  []stream.ExpressionFilter
	client *http.Client
	queue  chan RuleMatch
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	stderr func(string, ...any)
}

func NewRulesEngine(path string) (*RulesEngine, error) {
	return LoadRulesEngine(path)
}

func LoadRules(path string) (*RulesEngine, error) {
	return LoadRulesEngine(path)
}

func LoadRulesEngine(path string) (*RulesEngine, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading rules file %q: %w", path, err)
	}
	rules, err := parseRulesYAML(data)
	if err != nil {
		return nil, fmt.Errorf("parsing rules file %q: %w", path, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	engine := &RulesEngine{
		rules: rules, client: &http.Client{Timeout: 10 * time.Second},
		queue: make(chan RuleMatch, 256), ctx: ctx, cancel: cancel,
		stderr: func(string, ...any) {},
	}
	engine.bound = make([]stream.ExpressionFilter, 0, len(rules))
	for _, rule := range rules {
		filter, err := stream.CompileExpression(rule.Condition)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("rule %q: %w", rule.Name, err)
		}
		engine.bound = append(engine.bound, filter)
	}
	engine.wg.Add(1)
	go engine.runDispatcher()
	return engine, nil
}

func parseRulesYAML(data []byte) ([]Rule, error) {
	type rawRule struct {
		Name      string    `yaml:"name"`
		Condition string    `yaml:"condition"`
		Action    yaml.Node `yaml:"action"`
		URL       string    `yaml:"url"`
		Webhook   string    `yaml:"webhook"`
		Slack     string    `yaml:"slack"`
	}
	var wrapped struct {
		Rules []rawRule `yaml:"rules"`
	}
	if err := yaml.Unmarshal(data, &wrapped); err != nil {
		return nil, err
	}
	raw := wrapped.Rules
	if raw == nil {
		if err := yaml.Unmarshal(data, &raw); err != nil {
			return nil, err
		}
	}
	rules := make([]Rule, 0, len(raw))
	for i, r := range raw {
		r.Name = strings.TrimSpace(r.Name)
		r.Condition = strings.TrimSpace(r.Condition)
		if r.Name == "" {
			return nil, fmt.Errorf("rule %d: name is required", i+1)
		}
		if r.Condition == "" {
			return nil, fmt.Errorf("rule %q: condition is required", r.Name)
		}
		if _, err := stream.CompileExpression(r.Condition); err != nil {
			return nil, fmt.Errorf("rule %q: %w", r.Name, err)
		}
		action := RuleAction{URL: r.URL, Webhook: r.Webhook, Slack: r.Slack}
		if r.Action.Kind != 0 {
			if r.Action.Kind == yaml.ScalarNode {
				action.Type = strings.ToLower(strings.TrimSpace(r.Action.Value))
			} else {
				var object struct {
					Type    string `yaml:"type"`
					URL     string `yaml:"url"`
					Webhook string `yaml:"webhook"`
					Slack   string `yaml:"slack"`
				}
				if err := r.Action.Decode(&object); err != nil {
					return nil, fmt.Errorf("rule %q: invalid action: %w", r.Name, err)
				}
				action.Type = strings.ToLower(strings.TrimSpace(object.Type))
				action.URL = firstRuleValue(strings.TrimSpace(object.URL), action.URL)
				action.Webhook = firstRuleValue(strings.TrimSpace(object.Webhook), action.Webhook)
				action.Slack = firstRuleValue(strings.TrimSpace(object.Slack), action.Slack)
			}
		}
		if action.Type == "" {
			switch {
			case action.Webhook != "" || action.URL != "" && action.Type == "":
				action.Type = "webhook"
			case action.Slack != "":
				action.Type = "slack"
			default:
				action.Type = "log"
			}
		}
		rules = append(rules, Rule{Name: r.Name, Condition: r.Condition, Action: action})
	}
	return rules, nil
}

func firstRuleValue(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func (e *RulesEngine) Evaluate(record stream.Record) ([]RuleMatch, error) {
	if e == nil {
		return nil, nil
	}
	matches := make([]RuleMatch, 0)
	for i, filter := range e.bound {
		matched, err := filter.Match(record)
		if err != nil {
			return nil, fmt.Errorf("rule %q: %w", e.rules[i].Name, err)
		}
		if matched {
			matches = append(matches, RuleMatch{Rule: e.rules[i], Record: record})
		}
	}
	return matches, nil
}

func (e *RulesEngine) Match(record stream.Record) (bool, error) {
	matches, err := e.Evaluate(record)
	return len(matches) > 0, err
}

func (e *RulesEngine) Dispatch(record stream.Record) {
	matches, err := e.Evaluate(record)
	if err != nil {
		e.stderr("rule engine: %v", err)
		return
	}
	for _, match := range matches {
		select {
		case e.queue <- match:
		default:
			e.stderr("rule engine: alert queue is full; dropping rule %q", match.Rule.Name)
		}
	}
}

func (e *RulesEngine) runDispatcher() {
	defer e.wg.Done()
	for {
		select {
		case <-e.ctx.Done():
			return
		case match := <-e.queue:
			if err := e.dispatch(match); err != nil {
				e.stderr("rule engine: dispatching rule %q: %v", match.Rule.Name, err)
			}
		}
	}
}

func (e *RulesEngine) dispatch(match RuleMatch) error {
	action := match.Rule.Action
	url := firstRuleValue(action.URL, action.Webhook, action.Slack)
	switch action.Type {
	case "log":
		e.stderr("rule engine: rule %q matched record %s", match.Rule.Name, match.Record.ID)
		return nil
	case "webhook", "slack":
		if url == "" {
			return fmt.Errorf("action %q requires a URL", action.Type)
		}
		body, err := json.Marshal(match.Record)
		if err != nil {
			return err
		}
		if action.Type == "slack" {
			body, err = json.Marshal(map[string]string{
				"text": fmt.Sprintf("Prism rule %q matched record %s", match.Rule.Name, match.Record.ID),
			})
			if err != nil {
				return err
			}
		}
		req, err := http.NewRequestWithContext(e.ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := e.client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("action returned HTTP %s", resp.Status)
		}
		return nil
	default:
		return fmt.Errorf("unsupported action type %q", action.Type)
	}
}

func (e *RulesEngine) SetStderr(stderr func(string, ...any)) {
	if e != nil && stderr != nil {
		e.stderr = stderr
	}
}

func (e *RulesEngine) Close() {
	if e == nil {
		return
	}
	e.cancel()
	e.wg.Wait()
}

type RulesSink struct {
	next   stream.Sink
	engine *RulesEngine
}

func NewRulesSink(next stream.Sink, engine *RulesEngine) *RulesSink {
	return &RulesSink{next: next, engine: engine}
}

func (s *RulesSink) Emit(record stream.Record) error {
	if s.engine != nil {
		s.engine.Dispatch(record)
	}
	return s.next.Emit(record)
}

func (s *RulesSink) Flush() error {
	return s.next.Flush()
}

// CompileRulesWithWebhook configures the supplied webhook to receive each CEP
// alert as a JSON payload. Ordinary expression filters do not emit alerts.
func CompileRulesWithWebhook(webhook *sink.Webhook, exprs ...string) (*ruleEngine, error) {
	if webhook == nil {
		return nil, fmt.Errorf("rule engine: webhook is required")
	}
	return CompileRulesWithOptions(rules.Options{
		OnAlert: func(alert rules.Alert) error {
			return webhook.EmitJSON(alert)
		},
	}, exprs...)
}

// Close gracefully closes any registered alert sinks.
func (e *ruleEngine) Close() error {
	var errs []string
	for _, s := range e.alertSinks {
		if err := s.Close(); err != nil {
			errs = append(errs, err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("closing alert sinks: %s", strings.Join(errs, "; "))
	}
	return nil
}

// ParseAlertRule parses a CLI --alert-rule specification of the form
// "name=...,severity=...,expr=..." (with optional "description=...") and
// compiles its filter expression.
func ParseAlertRule(spec string) (AlertRule, error) {
	raw := strings.TrimSpace(spec)
	if raw == "" {
		return AlertRule{}, errors.New("alert rule must not be empty")
	}

	parts := splitAlertRuleFields(raw)
	var rule AlertRule
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			return AlertRule{}, fmt.Errorf("invalid alert rule segment %q: want key=value", part)
		}
		key := strings.ToLower(strings.TrimSpace(k))
		val := strings.TrimSpace(v)
		switch key {
		case "name":
			rule.Name = val
		case "severity":
			if !isValidAlertSeverity(val) {
				return AlertRule{}, fmt.Errorf("invalid alert rule severity %q: want info, warning, error, or critical", val)
			}
			rule.Severity = strings.ToLower(val)
		case "expr", "expression":
			rule.Expression = val
		case "description", "desc":
			rule.Description = val
		default:
			return AlertRule{}, fmt.Errorf("unknown alert rule key %q (want name, severity, expr, description)", key)
		}
	}

	if rule.Name == "" {
		return AlertRule{}, fmt.Errorf("alert rule %q is missing required key \"name\"", spec)
	}
	if rule.Expression == "" {
		return AlertRule{}, fmt.Errorf("alert rule %q is missing required key \"expr\"", spec)
	}
	if rule.Severity == "" {
		rule.Severity = "info"
	}
	f, err := stream.CompileExpression(rule.Expression)
	if err != nil {
		return AlertRule{}, fmt.Errorf("compiling alert rule %q: %w", rule.Name, err)
	}
	rule.Filter = f
	return rule, nil
}

func isValidAlertSeverity(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "info", "warn", "warning", "error", "err", "critical", "crit", "fatal":
		return true
	default:
		return false
	}
}

// splitAlertRuleFields splits a comma-separated key=value rule specification
// while preserving commas inside quotes or inside expression arguments that do
// not begin a new key=value pair.
func splitAlertRuleFields(s string) []string {
	var out []string
	start := 0
	var quote byte
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if quote != 0 {
			if ch == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if ch == quote {
				quote = 0
			}
			continue
		}
		if ch == '"' || ch == '\'' {
			quote = ch
			continue
		}
		if ch == ',' && startsKeyValuePair(s[i+1:]) {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	out = append(out, s[start:])
	return out
}

func startsKeyValuePair(rest string) bool {
	rest = strings.TrimLeft(rest, " \t")
	if rest == "" {
		return false
	}
	i := 0
	for i < len(rest) {
		c := rest[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || (i > 0 && ((c >= '0' && c <= '9') || c == '-')) {
			i++
			continue
		}
		break
	}
	if i == 0 || i >= len(rest) || rest[i] != '=' {
		return false
	}
	if i+1 < len(rest) && rest[i+1] == '=' {
		return false
	}
	return true
}

// alertEvalSink wraps a stream.Sink, evaluating alert rules on every emitted
// record and draining alert dispatchers when closed.
type alertEvalSink struct {
	next   stream.Sink
	engine *ruleEngine
}

func (a *alertEvalSink) Emit(r stream.Record) error {
	if err := a.next.Emit(r); err != nil {
		return err
	}
	a.engine.EvaluateAndAlert(context.Background(), r)
	return nil
}

func (a *alertEvalSink) Flush() error {
	return a.next.Flush()
}

func (a *alertEvalSink) Close() error {
	var errs []error
	if closer, ok := a.next.(io.Closer); ok {
		errs = append(errs, closer.Close())
	}
	errs = append(errs, a.engine.Close())
	return errors.Join(errs...)
}
