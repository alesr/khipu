package series

import (
	"encoding/binary"
	"slices"

	"github.com/go-faster/city"
)

// ID represents a 128-bit series identity hash.
// Maps directly to ClickHouse UInt128.
type ID = city.U128

// ComputeID returns a deterministic CityHash128 of the fields that uniquely identify a series.
// Each field is length-prefixed (4-byte big-endian) so keys/values with arbitrary content
// never collide. Map keys are sorted before hashing to eliminate Go's random iteration order.
//
// Changing field set or encoding breaks continuity with stored SeriesID values.
//
// Included: resourceAttrs, scopeName, scopeVersion, metricName, attrs.
// Excluded: MetricDescription, MetricUnit, ServiceName (derived from resourceAttrs).
func ComputeID(resourceAttrs map[string]string, scopeName, scopeVersion, metricName string, attrs map[string]string) ID {
	buf := make([]byte, 0, 256)

	buf = appendSortedMap(buf, resourceAttrs)
	buf = appendLengthPrefixed(buf, scopeName)
	buf = appendLengthPrefixed(buf, scopeVersion)
	buf = appendLengthPrefixed(buf, metricName)
	buf = appendSortedMap(buf, attrs)

	return city.CH128(buf)
}

// appendSortedMap appends length-prefixed key-value pairs in sorted key order.
func appendSortedMap(buf []byte, m map[string]string) []byte {
	if len(m) == 0 {
		return buf
	}

	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	slices.Sort(keys)

	for _, k := range keys {
		buf = appendLengthPrefixed(buf, k)
		buf = appendLengthPrefixed(buf, m[k])
	}
	return buf
}

func appendLengthPrefixed(buf []byte, s string) []byte {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(s)))
	buf = append(buf, lenBuf[:]...)
	buf = append(buf, s...)
	return buf
}
