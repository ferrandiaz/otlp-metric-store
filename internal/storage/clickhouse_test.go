package storage

import "testing"

// The durability contract — an insert is ACKed only after its rows are
// written into the table — depends on the client pinning these settings.
// Server defaults vary across ClickHouse versions and would silently mask
// their removal, so guard the pin itself.
func TestClickHouseOptionsPinAsyncInsertSettings(t *testing.T) {
	opts := clickhouseOptions("localhost:9000", "default", "default", "")

	for setting, want := range map[string]any{
		"async_insert":                     1,
		"wait_for_async_insert":            1,
		"async_insert_busy_timeout_max_ms": 1000,
	} {
		got, ok := opts.Settings[setting]
		if !ok {
			t.Errorf("expected connection setting %q to be pinned, but it is absent", setting)
			continue
		}
		if got != want {
			t.Errorf("expected connection setting %q=%v, got %v", setting, want, got)
		}
	}
}
