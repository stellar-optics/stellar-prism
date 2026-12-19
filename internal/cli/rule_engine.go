package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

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
	// Do not mistake '==' in an expression for a key=value assignment.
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
