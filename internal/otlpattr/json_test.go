package otlpattr

import (
	"math"
	"testing"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

func strVal(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

func intVal(i int64) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: i}}
}

func doubleVal(f float64) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: f}}
}

func boolVal(b bool) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: b}}
}

func bytesVal(b []byte) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: b}}
}

func arrayVal(vs ...*commonpb.AnyValue) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: vs}}}
}

func kvlistVal(kvs ...*commonpb.KeyValue) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{Values: kvs}}}
}

func kv(key string, v *commonpb.AnyValue) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: v}
}

func TestCanonicalJSONMap_PreservesValueTypes(t *testing.T) {
	cases := map[string]struct {
		value *commonpb.AnyValue
		want  string
	}{
		"string":            {strVal("web"), `"web"`},
		"numeric string":    {strVal("1"), `"1"`},
		"int":               {intVal(1), `1`},
		"negative int":      {intVal(-42), `-42`},
		"double":            {doubleVal(1.5), `1.5`},
		"integral double":   {doubleVal(1), `1.0`},
		"exponent double":   {doubleVal(1e21), `1e+21`},
		"NaN":               {doubleVal(math.NaN()), `"NaN"`},
		"positive infinity": {doubleVal(math.Inf(1)), `"Infinity"`},
		"negative infinity": {doubleVal(math.Inf(-1)), `"-Infinity"`},
		"bool":              {boolVal(true), `true`},
		"boolean string":    {strVal("true"), `"true"`},
		"bytes":             {bytesVal([]byte{0x01, 0x02}), `"AQI="`},
		"nil value":         {nil, `null`},
		"escaped string":    {strVal("a\"b\n"), `"a\"b\n"`},
		"array": {
			arrayVal(intVal(1), strVal("two"), boolVal(false)),
			`[1,"two",false]`,
		},
		"nested kvlist sorted": {
			kvlistVal(kv("z", intVal(1)), kv("a", strVal("x"))),
			`{"a":"x","z":1}`,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			m := CanonicalJSONMap([]*commonpb.KeyValue{kv("k", tc.value)})
			if got := m["k"]; got != tc.want {
				t.Errorf("expected %s, got %s", tc.want, got)
			}
		})
	}
}

func TestCanonicalJSONMap_DuplicateKeysLastWins(t *testing.T) {
	m := CanonicalJSONMap([]*commonpb.KeyValue{
		kv("k", strVal("old")),
		kv("k", strVal("new")),
	})
	if len(m) != 1 || m["k"] != `"new"` {
		t.Errorf("expected last occurrence to win, got %v", m)
	}
}

func TestCanonicalJSONMap_NestedDuplicatesAndOrder(t *testing.T) {
	a := CanonicalJSONMap([]*commonpb.KeyValue{
		kv("k", kvlistVal(kv("b", intVal(2)), kv("a", intVal(1)), kv("a", intVal(9)))),
	})
	b := CanonicalJSONMap([]*commonpb.KeyValue{
		kv("k", kvlistVal(kv("a", intVal(9)), kv("b", intVal(2)))),
	})
	if a["k"] != b["k"] {
		t.Errorf("nested canonicalization differs: %s vs %s", a["k"], b["k"])
	}
	if want := `{"a":9,"b":2}`; a["k"] != want {
		t.Errorf("expected %s, got %s", want, a["k"])
	}
}

func TestCanonicalJSONMap_Empty(t *testing.T) {
	if m := CanonicalJSONMap(nil); len(m) != 0 {
		t.Errorf("expected empty map for nil input, got %v", m)
	}
}
