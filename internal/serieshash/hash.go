// Package serieshash computes a stable 64-bit identity hash for a metric
// time series. The hash is the join key between the metadata lookup table
// and the per-type value tables in ClickHouse.
//
// The identity follows the OpenTelemetry metrics data model: a metric
// stream is identified by the originating resource, the instrumentation
// scope (name, version, attributes), the metric name, unit and data point
// type — including a Sum's aggregation temporality and monotonicity — and
// the data point attributes. Resource/scope schema URLs are included so
// semantic-convention upgrades do not share one metadata row. Description
// is display metadata and is deliberately excluded. Service name is not a
// separate input: it is one of the resource attributes.
//
// Attribute values are hashed with their OTLP types via a type-tagged
// binary encoding, so integer 1, string "1" and true/"true" produce
// distinct identities, and arrays/nested maps cannot collide with their
// stringified forms. A UInt64 (xxhash) is used instead of a SHA-256 hex
// string so ClickHouse can use it directly as a compact primary-key
// component.
package serieshash

import (
	"encoding/binary"
	"math"
	"sort"

	"github.com/cespare/xxhash/v2"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// Identity is the set of fields that uniquely identify a metric time
// series (an OTLP "metric stream"). Attributes are the raw OTLP key/value
// pairs; their values are hashed with their types.
type Identity struct {
	MetricName string
	// MetricType discriminates the data point type (gauge, sum, ...):
	// streams of different point types are different streams even when
	// every other field matches.
	MetricType string
	Unit       string
	// AggregationTemporality and IsMonotonic are identifying for Sum
	// streams; leave zero for types that do not carry them.
	AggregationTemporality int32
	IsMonotonic            bool

	ResourceAttributes []*commonpb.KeyValue
	ResourceSchemaURL  string
	ScopeName          string
	ScopeVersion       string
	ScopeAttributes    []*commonpb.KeyValue
	ScopeSchemaURL     string
	Attributes         []*commonpb.KeyValue
}

// Hash returns the 64-bit identity hash for the series. Fields are written
// in a fixed order with length-prefixed or fixed-width encodings, so no
// two distinct identities produce the same byte stream.
func Hash(id Identity) uint64 {
	d := xxhash.New()
	writeString(d, id.MetricName)
	writeString(d, id.MetricType)
	writeString(d, id.Unit)
	writeInt32(d, id.AggregationTemporality)
	writeBool(d, id.IsMonotonic)
	writeAttributes(d, id.ResourceAttributes)
	writeString(d, id.ResourceSchemaURL)
	writeString(d, id.ScopeName)
	writeString(d, id.ScopeVersion)
	writeAttributes(d, id.ScopeAttributes)
	writeString(d, id.ScopeSchemaURL)
	writeAttributes(d, id.Attributes)
	return d.Sum64()
}

// Type tags for AnyValue variants. The tag keeps values of different types
// distinct even when their contents encode to the same bytes (integer 1
// vs the string "1", bytes vs the equal string).
const (
	tagEmpty  byte = 0
	tagString byte = 1
	tagBool   byte = 2
	tagInt    byte = 3
	tagDouble byte = 4
	tagBytes  byte = 5
	tagArray  byte = 6
	tagKVList byte = 7
)

// writeValue writes one type-tagged OTLP value. Arrays keep their order
// (order is significant in OTLP); nested maps are canonicalized like
// top-level attribute maps.
func writeValue(d *xxhash.Digest, v *commonpb.AnyValue) {
	switch val := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		writeTag(d, tagString)
		writeString(d, val.StringValue)
	case *commonpb.AnyValue_BoolValue:
		writeTag(d, tagBool)
		writeBool(d, val.BoolValue)
	case *commonpb.AnyValue_IntValue:
		writeTag(d, tagInt)
		writeUint64(d, uint64(val.IntValue))
	case *commonpb.AnyValue_DoubleValue:
		writeTag(d, tagDouble)
		writeUint64(d, canonicalFloatBits(val.DoubleValue))
	case *commonpb.AnyValue_BytesValue:
		writeTag(d, tagBytes)
		writeBytes(d, val.BytesValue)
	case *commonpb.AnyValue_ArrayValue:
		writeTag(d, tagArray)
		values := val.ArrayValue.GetValues()
		writeUint64(d, uint64(len(values)))
		for _, elem := range values {
			writeValue(d, elem)
		}
	case *commonpb.AnyValue_KvlistValue:
		writeTag(d, tagKVList)
		writeAttributes(d, val.KvlistValue.GetValues())
	default:
		// nil AnyValue or an empty oneof: a real (typed) value must never
		// encode identically, hence the dedicated tag.
		writeTag(d, tagEmpty)
	}
}

// writeAttributes writes a count-prefixed, key-sorted sequence of
// length-prefixed keys and tagged values, making the encoding independent
// of attribute order. Duplicate keys keep the last occurrence — OTLP
// declares such maps invalid, so any deterministic choice works; last-wins
// matches the storage encoding in internal/otlpattr.
func writeAttributes(d *xxhash.Digest, kvs []*commonpb.KeyValue) {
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

	writeUint64(d, uint64(len(keys)))
	for _, k := range keys {
		writeString(d, k)
		writeValue(d, byKey[k])
	}
}

// canonicalFloatBits returns the IEEE-754 bits of f with every NaN
// collapsed to one canonical pattern, so NaNs with different payloads
// (which compare equal for identity purposes) hash equally.
func canonicalFloatBits(f float64) uint64 {
	if math.IsNaN(f) {
		return 0x7FF8000000000000
	}
	if f == 0 {
		return 0
	}
	return math.Float64bits(f)
}

// writeString writes a length-prefixed string so field boundaries cannot
// shift and produce colliding encodings.
func writeString(d *xxhash.Digest, s string) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(s)))
	_, _ = d.Write(lenBuf[:])
	_, _ = d.WriteString(s)
}

// writeBytes writes a length-prefixed byte slice.
func writeBytes(d *xxhash.Digest, b []byte) {
	var lenBuf [8]byte
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(b)))
	_, _ = d.Write(lenBuf[:])
	_, _ = d.Write(b)
}

func writeTag(d *xxhash.Digest, t byte) {
	_, _ = d.Write([]byte{t})
}

func writeBool(d *xxhash.Digest, b bool) {
	v := byte(0)
	if b {
		v = 1
	}
	_, _ = d.Write([]byte{v})
}

func writeInt32(d *xxhash.Digest, v int32) {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], uint32(v))
	_, _ = d.Write(buf[:])
}

func writeUint64(d *xxhash.Digest, v uint64) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], v)
	_, _ = d.Write(buf[:])
}
