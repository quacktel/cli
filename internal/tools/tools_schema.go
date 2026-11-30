package tools

import (
	"context"
	"fmt"
	"time"
)

const topAttrKeys = 50

type DescribeSchemaInput struct {
	Service   string `json:"service,omitempty" jsonschema:"Only count attribute keys for this service."`
	EventName string `json:"event_name,omitempty" jsonschema:"Only count log attribute keys for this event name; spans are unaffected."`
}

type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type AttributeKey struct {
	Key     string `json:"key"`
	Count   int64  `json:"count"`
	Example string `json:"example"`
}

type SignalSchema struct {
	Columns          []Column       `json:"columns"`
	TopAttributeKeys []AttributeKey `json:"top_attribute_keys"`
}

type SchemaOutput struct {
	Logs      SignalSchema `json:"logs"`
	Spans     SignalSchema `json:"spans"`
	Truncated bool         `json:"truncated"`
	Note      string       `json:"note"`
}

func (r *Runner) DescribeSchema(ctx context.Context, in DescribeSchemaInput) (SchemaOutput, error) {
	svc, err := r.scope(in.Service)
	if err != nil {
		return SchemaOutput{}, err
	}
	since := r.now().Add(-defaultWindow).UTC()

	out := SchemaOutput{Note: untrustedNote}
	if out.Logs, err = r.describeSignal(ctx, "logs", "time", svc, in.EventName, since, &out.Truncated); err != nil {
		return SchemaOutput{}, err
	}
	if out.Spans, err = r.describeSignal(ctx, "spans", "start_time", svc, "", since, &out.Truncated); err != nil {
		return SchemaOutput{}, err
	}

	return out, nil
}

func (r *Runner) describeSignal(ctx context.Context, view, timeCol, svc, eventName string, since time.Time, truncated *bool) (SignalSchema, error) {
	cols, err := r.Eng.Query(ctx, "SELECT column_name, column_type FROM (DESCRIBE "+view+")", maxLimit)
	if err != nil {
		return SignalSchema{}, fmt.Errorf("failed to describe schema: %w", err)
	}
	sig := SignalSchema{Columns: make([]Column, 0, len(cols.Rows))}
	for _, row := range cols.Rows {
		name, _ := row[0].(string)
		typ, _ := row[1].(string)
		sig.Columns = append(sig.Columns, Column{Name: name, Type: typ})
	}

	inner := newQuery("SELECT unnest(map_keys(attrs)) AS key, attrs FROM "+view+" WHERE "+timeCol+" >= ?", since)
	if svc != "" {
		inner.add("AND service_name = ?", svc)
	}
	if eventName != "" {
		inner.add("AND event_name = ?", eventName)
	}
	q := newQuery("SELECT key, count(*)::BIGINT AS n, any_value(attrs[key]) AS example FROM ("+inner.sql.String()+") GROUP BY key ORDER BY n DESC, key", inner.args...)
	res, err := r.run(ctx, q, topAttrKeys)
	if err != nil {
		return SignalSchema{}, fmt.Errorf("failed to list attribute keys: %w", err)
	}
	sig.TopAttributeKeys = make([]AttributeKey, 0, len(res.Rows))
	for _, row := range res.Rows {
		k, _ := row[0].(string)
		n, _ := row[1].(int64)
		ex, _ := row[2].(string)
		sig.TopAttributeKeys = append(sig.TopAttributeKeys, AttributeKey{
			Key: truncateString(k, maxStringLen, truncated), Count: n, Example: truncateString(ex, maxExampleLen, truncated),
		})
	}

	return sig, nil
}
