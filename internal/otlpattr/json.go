// Package otlpattr converts OTLP attributes into the representation stored
// in ClickHouse: a Map(String, String) whose values are canonical JSON, so
// the stored form preserves OTLP value types instead of collapsing them to
// display strings (integer 1 is stored as 1, string "1" as "1" with
// quotes, booleans bare, arrays and nested maps as JSON structures).
//
// The encoding is canonical — nested map keys are sorted and duplicate
// keys resolve last-wins (matching internal/serieshash) — so equal values
// always produce byte-equal strings. Two documented ambiguities remain in
// this display encoding (not in the identity hash, which is type-tagged):
// bytes values are stored as base64 JSON strings, indistinguishable from a
// string holding the same base64 text (OTLP/JSON has the same property),
// and non-finite doubles are stored as the JSON strings "NaN", "Infinity"
// and "-Infinity" because JSON has no literals for them.
package otlpattr

import (
	"encoding/base64"
	"encoding/json"
	"math"
	"sort"
	"strconv"
	"strings"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// CanonicalJSONMap converts OTLP attributes to a key → canonical-JSON-value
// map suitable for a ClickHouse Map(String, String) column. Duplicate keys
// keep the last occurrence.
func CanonicalJSONMap(kvs []*commonpb.KeyValue) map[string]string {
	m := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		m[kv.GetKey()] = string(appendCanonicalJSON(nil, kv.GetValue()))
	}
	return m
}

// appendCanonicalJSON appends the canonical JSON encoding of v to dst.
func appendCanonicalJSON(dst []byte, v *commonpb.AnyValue) []byte {
	switch val := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return appendJSONString(dst, val.StringValue)
	case *commonpb.AnyValue_BoolValue:
		return strconv.AppendBool(dst, val.BoolValue)
	case *commonpb.AnyValue_IntValue:
		return strconv.AppendInt(dst, val.IntValue, 10)
	case *commonpb.AnyValue_DoubleValue:
		return appendJSONDouble(dst, val.DoubleValue)
	case *commonpb.AnyValue_BytesValue:
		return appendJSONString(dst, base64.StdEncoding.EncodeToString(val.BytesValue))
	case *commonpb.AnyValue_ArrayValue:
		dst = append(dst, '[')
		for i, elem := range val.ArrayValue.GetValues() {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendCanonicalJSON(dst, elem)
		}
		return append(dst, ']')
	case *commonpb.AnyValue_KvlistValue:
		return appendCanonicalJSONObject(dst, val.KvlistValue.GetValues())
	default:
		// nil AnyValue or an empty oneof.
		return append(dst, "null"...)
	}
}

// appendCanonicalJSONObject appends a nested attribute map as a JSON object
// with sorted keys and last-wins duplicate resolution.
func appendCanonicalJSONObject(dst []byte, kvs []*commonpb.KeyValue) []byte {
	byKey := make(map[string]*commonpb.AnyValue, len(kvs))
	keys := make([]string, 0, len(kvs))
	for _, kv := range kvs {
		key := kv.GetKey()
		if _, seen := byKey[key]; !seen {
			keys = append(keys, key)
		}
		byKey[key] = kv.GetValue()
	}
	sort.Strings(keys)

	dst = append(dst, '{')
	for i, k := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONString(dst, k)
		dst = append(dst, ':')
		dst = appendCanonicalJSON(dst, byKey[k])
	}
	return append(dst, '}')
}

// appendJSONDouble encodes a double so it never reads as a JSON integer:
// integral finite values keep a trailing ".0" (double 1 stores as 1.0,
// int 1 as 1). Non-finite values become JSON strings.
func appendJSONDouble(dst []byte, f float64) []byte {
	switch {
	case math.IsNaN(f):
		return append(dst, `"NaN"`...)
	case math.IsInf(f, 1):
		return append(dst, `"Infinity"`...)
	case math.IsInf(f, -1):
		return append(dst, `"-Infinity"`...)
	}
	s := strconv.FormatFloat(f, 'g', -1, 64)
	if !strings.ContainsAny(s, ".eE") {
		s += ".0"
	}
	return append(dst, s...)
}

// appendJSONString appends s as a JSON string literal.
func appendJSONString(dst []byte, s string) []byte {
	// encoding/json never fails on a string and handles all escaping.
	b, _ := json.Marshal(s)
	return append(dst, b...)
}
