package serieshash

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

func strKV(key, value string) *commonpb.KeyValue {
	return kv(key, strVal(value))
}

func baseIdentity() Identity {
	return Identity{
		MetricName: "http.server.duration",
		MetricType: "gauge",
		Unit:       "ms",
		ResourceAttributes: []*commonpb.KeyValue{
			strKV("service.name", "checkout"),
			strKV("deployment.env", "prod"),
			strKV("k8s.pod.name", "checkout-5f6d8"),
			strKV("telemetry.sdk.name", "opentelemetry"),
		},
		ScopeName:    "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp",
		ScopeVersion: "0.49.0",
		ScopeAttributes: []*commonpb.KeyValue{
			strKV("scope.kind", "http"),
		},
		Attributes: []*commonpb.KeyValue{
			strKV("http.method", "GET"),
			kv("http.status_code", intVal(200)),
		},
	}
}

func TestHashIsDeterministic(t *testing.T) {
	a := Hash(baseIdentity())
	for i := 0; i < 100; i++ {
		if b := Hash(baseIdentity()); a != b {
			t.Fatalf("hash not deterministic: %d != %d (iteration %d)", a, b, i)
		}
	}
}

func TestHashIgnoresAttributeOrder(t *testing.T) {
	a := baseIdentity()

	b := baseIdentity()
	// Reverse the attribute slices: OTLP attribute order is not identity.
	for i, j := 0, len(b.ResourceAttributes)-1; i < j; i, j = i+1, j-1 {
		b.ResourceAttributes[i], b.ResourceAttributes[j] = b.ResourceAttributes[j], b.ResourceAttributes[i]
	}
	b.Attributes[0], b.Attributes[1] = b.Attributes[1], b.Attributes[0]

	if Hash(a) != Hash(b) {
		t.Fatal("hash depends on attribute order")
	}
}

func TestHashChangesWhenAnyIdentityFieldChanges(t *testing.T) {
	base := Hash(baseIdentity())

	mutations := map[string]func(*Identity){
		"MetricName":              func(id *Identity) { id.MetricName = "http.server.duration2" },
		"MetricType":              func(id *Identity) { id.MetricType = "sum" },
		"Unit":                    func(id *Identity) { id.Unit = "s" },
		"AggregationTemporality":  func(id *Identity) { id.AggregationTemporality = 2 },
		"IsMonotonic":             func(id *Identity) { id.IsMonotonic = true },
		"ResourceSchemaURL":       func(id *Identity) { id.ResourceSchemaURL = "https://opentelemetry.io/schemas/1.24.0" },
		"ScopeName":               func(id *Identity) { id.ScopeName = "other-scope" },
		"ScopeVersion":            func(id *Identity) { id.ScopeVersion = "0.50.0" },
		"ScopeSchemaURL":          func(id *Identity) { id.ScopeSchemaURL = "https://opentelemetry.io/schemas/1.25.0" },
		"ResourceAttributesValue": func(id *Identity) { id.ResourceAttributes[1] = strKV("deployment.env", "staging") },
		"ResourceAttributesKey":   func(id *Identity) { id.ResourceAttributes = append(id.ResourceAttributes, strKV("extra", "x")) },
		"ScopeAttributesValue":    func(id *Identity) { id.ScopeAttributes[0] = strKV("scope.kind", "grpc") },
		"ScopeAttributesKey":      func(id *Identity) { id.ScopeAttributes = append(id.ScopeAttributes, strKV("extra", "x")) },
		"AttributesValue":         func(id *Identity) { id.Attributes[1] = kv("http.status_code", intVal(500)) },
		"AttributesKey":           func(id *Identity) { id.Attributes = append(id.Attributes, strKV("http.route", "/cart")) },
	}

	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			id := baseIdentity()
			mutate(&id)
			if Hash(id) == base {
				t.Fatalf("mutating %s did not change the hash", name)
			}
		})
	}
}

// Concatenating fields naively (without length prefixes or separators) makes
// distinct identities collide when a boundary shifts. Guard against that.
func TestHashFieldBoundariesDoNotCollide(t *testing.T) {
	cases := map[string][2]Identity{
		"metric name/type boundary": {
			{MetricName: "ab", MetricType: "c"},
			{MetricName: "a", MetricType: "bc"},
		},
		"type/unit boundary": {
			{MetricType: "ab", Unit: "c"},
			{MetricType: "a", Unit: "bc"},
		},
		"scope name/version boundary": {
			{ScopeName: "ab", ScopeVersion: "c"},
			{ScopeName: "a", ScopeVersion: "bc"},
		},
		"attribute key/value boundary": {
			{Attributes: []*commonpb.KeyValue{strKV("ab", "c")}},
			{Attributes: []*commonpb.KeyValue{strKV("a", "bc")}},
		},
		"attribute pair boundary": {
			{Attributes: []*commonpb.KeyValue{strKV("a", "b"), strKV("c", "d")}},
			{Attributes: []*commonpb.KeyValue{strKV("a", "b,c=d")}},
		},
		"resource vs datapoint attributes": {
			{ResourceAttributes: []*commonpb.KeyValue{strKV("a", "b")}},
			{Attributes: []*commonpb.KeyValue{strKV("a", "b")}},
		},
		"scope vs datapoint attributes": {
			{ScopeAttributes: []*commonpb.KeyValue{strKV("a", "b")}},
			{Attributes: []*commonpb.KeyValue{strKV("a", "b")}},
		},
		"array element boundary": {
			{Attributes: []*commonpb.KeyValue{kv("a", arrayVal(strVal("ab"), strVal("c")))}},
			{Attributes: []*commonpb.KeyValue{kv("a", arrayVal(strVal("a"), strVal("bc")))}},
		},
	}

	for name, pair := range cases {
		t.Run(name, func(t *testing.T) {
			if Hash(pair[0]) == Hash(pair[1]) {
				t.Fatalf("distinct identities collide: %+v vs %+v", pair[0], pair[1])
			}
		})
	}
}

// Attribute values carry their OTLP type into the hash: values whose string
// forms coincide must still produce distinct identities.
func TestHashDistinguishesValueTypes(t *testing.T) {
	cases := map[string][2]*commonpb.AnyValue{
		"int 1 vs string 1":        {intVal(1), strVal("1")},
		"bool true vs string true": {boolVal(true), strVal("true")},
		"double 1 vs int 1":        {doubleVal(1), intVal(1)},
		"bytes vs equal string":    {bytesVal([]byte("ab")), strVal("ab")},
		"empty string vs no value": {strVal(""), nil},
		"array of one vs scalar":   {arrayVal(strVal("x")), strVal("x")},
		"kvlist vs array":          {kvlistVal(strKV("k", "v")), arrayVal(strVal("v"))},
	}

	for name, pair := range cases {
		t.Run(name, func(t *testing.T) {
			a := Identity{Attributes: []*commonpb.KeyValue{kv("k", pair[0])}}
			b := Identity{Attributes: []*commonpb.KeyValue{kv("k", pair[1])}}
			if Hash(a) == Hash(b) {
				t.Fatalf("values of different types collide: %v vs %v", pair[0], pair[1])
			}
		})
	}
}

func TestHashArrayOrderIsSignificant(t *testing.T) {
	a := Identity{Attributes: []*commonpb.KeyValue{kv("k", arrayVal(intVal(1), intVal(2)))}}
	b := Identity{Attributes: []*commonpb.KeyValue{kv("k", arrayVal(intVal(2), intVal(1)))}}
	if Hash(a) == Hash(b) {
		t.Fatal("array order must be identity-significant")
	}
}

func TestHashNestedKVListIsOrderInsensitive(t *testing.T) {
	a := Identity{Attributes: []*commonpb.KeyValue{kv("k", kvlistVal(strKV("x", "1"), strKV("y", "2")))}}
	b := Identity{Attributes: []*commonpb.KeyValue{kv("k", kvlistVal(strKV("y", "2"), strKV("x", "1")))}}
	if Hash(a) != Hash(b) {
		t.Fatal("nested kvlist order must not affect the hash")
	}

	c := Identity{Attributes: []*commonpb.KeyValue{kv("k", kvlistVal(strKV("x", "1"), strKV("y", "3")))}}
	if Hash(a) == Hash(c) {
		t.Fatal("nested kvlist value change must change the hash")
	}
}

func TestHashDuplicateKeysLastWins(t *testing.T) {
	dup := Identity{Attributes: []*commonpb.KeyValue{strKV("a", "old"), strKV("a", "new")}}
	single := Identity{Attributes: []*commonpb.KeyValue{strKV("a", "new")}}
	if Hash(dup) != Hash(single) {
		t.Fatal("duplicate keys must resolve to the last occurrence")
	}
}

func TestHashCanonicalizesNaN(t *testing.T) {
	// Two NaNs with different payload bits are the same value for identity
	// purposes.
	a := Identity{Attributes: []*commonpb.KeyValue{kv("k", doubleVal(math.Float64frombits(0x7FF8000000000001)))}}
	b := Identity{Attributes: []*commonpb.KeyValue{kv("k", doubleVal(math.Float64frombits(0xFFF8000000000123)))}}
	if Hash(a) != Hash(b) {
		t.Fatal("NaN payloads must hash identically")
	}

	c := Identity{Attributes: []*commonpb.KeyValue{kv("k", doubleVal(0))}}
	if Hash(a) == Hash(c) {
		t.Fatal("NaN must not collide with zero")
	}
}

func TestHashCanonicalizesSignedZero(t *testing.T) {
	a := Identity{Attributes: []*commonpb.KeyValue{kv("k", doubleVal(0))}}
	b := Identity{Attributes: []*commonpb.KeyValue{kv("k", doubleVal(math.Copysign(0, -1)))}}
	if Hash(a) != Hash(b) {
		t.Fatal("+0.0 and -0.0 should hash identically")
	}
}

func TestHashTreatsNilAndEmptyAttributesTheSame(t *testing.T) {
	a := Identity{MetricName: "m", ResourceAttributes: nil, ScopeAttributes: nil, Attributes: nil}
	b := Identity{
		MetricName:         "m",
		ResourceAttributes: []*commonpb.KeyValue{},
		ScopeAttributes:    []*commonpb.KeyValue{},
		Attributes:         []*commonpb.KeyValue{},
	}
	if Hash(a) != Hash(b) {
		t.Fatal("nil and empty attribute slices should hash identically")
	}
}
