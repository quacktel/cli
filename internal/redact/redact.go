package redact

import (
	"slices"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

const placeholder = "[REDACTED]"

var defaultGlobs = []string{
	"*authorization*", "*cookie*", "*token", "*token.*", "*_token_*", "*bearer*", "*secret*",
	"*password*", "*api_key*", "*apikey*", "*credential*",
}

type Redactor struct {
	globs []string
}

func New(globs []string) *Redactor {
	return &Redactor{globs: slices.Clone(globs)}
}

func Default() *Redactor {
	return New(defaultGlobs)
}

// Logs masks matching attribute values in place and returns how many it masked.
func (r *Redactor) Logs(ld plog.Logs) int {
	n := 0
	for _, rl := range ld.ResourceLogs().All() {
		n += r.attrs(rl.Resource().Attributes())
		for _, sl := range rl.ScopeLogs().All() {
			n += r.attrs(sl.Scope().Attributes())
			for _, lr := range sl.LogRecords().All() {
				n += r.attrs(lr.Attributes())
			}
		}
	}
	return n
}

// Traces masks matching attribute values in place and returns how many it masked.
func (r *Redactor) Traces(td ptrace.Traces) int {
	n := 0
	for _, rs := range td.ResourceSpans().All() {
		n += r.attrs(rs.Resource().Attributes())
		for _, ss := range rs.ScopeSpans().All() {
			n += r.attrs(ss.Scope().Attributes())
			for _, sp := range ss.Spans().All() {
				n += r.attrs(sp.Attributes())
				for _, ev := range sp.Events().All() {
					n += r.attrs(ev.Attributes())
				}
				for _, l := range sp.Links().All() {
					n += r.attrs(l.Attributes())
				}
			}
		}
	}
	return n
}

func (r *Redactor) match(key string) bool {
	// Hyphens fold to underscores so header-style keys like X-API-KEY match *api_key*.
	key = strings.ReplaceAll(strings.ToLower(key), "-", "_")
	for _, g := range r.globs {
		if globMatch(g, key) {
			return true
		}
	}

	return false
}

// globMatch matches * and ? across all characters including '/'; path.Match stops * at '/'.
func globMatch(pattern, s string) bool {
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0
	for si < len(s) {
		switch {
		case pi < len(pattern) && (pattern[pi] == '?' || pattern[pi] == s[si]):
			pi++
			si++
		case pi < len(pattern) && pattern[pi] == '*':
			starIdx = pi
			matchIdx = si
			pi++
		case starIdx != -1:
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		default:
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}

	return pi == len(pattern)
}

func (r *Redactor) attrs(m pcommon.Map) int {
	n := 0
	for k, v := range m.All() {
		if r.match(k) {
			v.SetStr(placeholder)
			n++
			continue
		}
		n += r.value(v)
	}
	return n
}

func (r *Redactor) value(v pcommon.Value) int {
	switch v.Type() {
	case pcommon.ValueTypeMap:
		return r.attrs(v.Map())
	case pcommon.ValueTypeSlice:
		n := 0
		for _, e := range v.Slice().All() {
			n += r.value(e)
		}
		return n
	default:
		return 0
	}
}
