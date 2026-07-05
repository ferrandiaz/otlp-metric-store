package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// ClickHouseMetricsStore implements MetricsStore using a ClickHouse connection.
type ClickHouseMetricsStore struct {
	conn driver.Conn
}

// clickhouseOptions builds the connection options. The async-insert
// settings are pinned here by the client — never inherited from server
// defaults, which vary across versions (async inserts became the server
// default only recently: announced with 26.3, backported into late 26.2
// patches).
func clickhouseOptions(addr string, database string, username string, password string) *clickhouse.Options {
	return &clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{
			Database: database,
			Username: username,
			Password: password,
		},
		Settings: clickhouse.Settings{
			"max_execution_time": 60,
			// Batching is delegated to ClickHouse asynchronous inserts:
			// the server buffers rows across insert queries and writes
			// them as large parts. wait_for_async_insert=1 means an
			// insert is acknowledged only once its rows are written
			// into the target table — a process crash cannot lose
			// acknowledged data (host-level power loss still can,
			// absent fsync_after_insert or replication) and flush
			// errors surface on the failing request.
			"async_insert":          1,
			"wait_for_async_insert": 1,
			// Let the server buffer accumulate up to ~1s of inserts per
			// table (the ClickHouse Cloud default) for fewer, larger
			// parts; the adaptive algorithm flushes sooner under low
			// traffic.
			"async_insert_busy_timeout_max_ms": 1000,
		},
		DialTimeout: 5 * time.Second,
	}
}

// NewClickHouseMetricsStore creates a new ClickHouseMetricsStore connected to the given address.
func NewClickHouseMetricsStore(ctx context.Context, addr string, database string, username string, password string) (*ClickHouseMetricsStore, error) {
	conn, err := clickhouse.Open(clickhouseOptions(addr, database, username, password))
	if err != nil {
		return nil, fmt.Errorf("opening clickhouse connection: %w", err)
	}
	if err := conn.Ping(ctx); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("pinging clickhouse: %w", err)
	}
	return &ClickHouseMetricsStore{conn: conn}, nil
}

// Conn exposes the underlying connection for read queries (and tests).
func (s *ClickHouseMetricsStore) Conn() driver.Conn {
	return s.conn
}

// CreateTables executes DDL for the metadata lookup table and the value tables.
func (s *ClickHouseMetricsStore) CreateTables(ctx context.Context) error {
	ddls := []string{createMetadataTableSQL}
	for _, table := range pointTables {
		ddls = append(ddls, numberPointTableDDL(table))
	}
	for _, ddl := range ddls {
		if err := s.conn.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("creating table: %w", err)
		}
	}
	return nil
}

// InsertBatch writes metadata first, then the point tables concurrently:
// the tables are independent of each other, and each waited insert can
// block up to the server's async-insert flush timeout.
func (s *ClickHouseMetricsStore) InsertBatch(ctx context.Context, batch WriteBatch) error {
	if len(batch.Metadata) > 0 {
		if err := s.insertMetadata(ctx, batch.Metadata); err != nil {
			return err
		}
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for metricType, rows := range batch.Points {
		if len(rows) == 0 {
			continue
		}
		table, ok := pointTables[metricType]
		if !ok {
			mu.Lock()
			errs = append(errs, fmt.Errorf("no value table for metric type %q", metricType))
			mu.Unlock()
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.insertPoints(ctx, table, rows); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

// insertMetadata batch-inserts series identity rows into otel_metrics_metadata.
func (s *ClickHouseMetricsStore) insertMetadata(ctx context.Context, rows []MetadataRow) error {
	batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO otel_metrics_metadata")
	if err != nil {
		return fmt.Errorf("preparing metadata batch: %w", err)
	}
	for _, r := range rows {
		// Order must match the column order in createMetadataTableSQL.
		if err := batch.Append(
			r.SeenDate,
			r.MetricName,
			r.MetricHash,
			string(r.MetricType),
			r.ServiceName,
			r.FirstSeen,
			r.LastSeen,
			r.MetricDescription,
			r.MetricUnit,
			r.ResourceAttributes,
			r.ResourceSchemaUrl,
			r.ScopeName,
			r.ScopeVersion,
			r.ScopeAttributes,
			r.ScopeSchemaUrl,
			r.Attributes,
			r.SumAggregationTemporality,
			r.SumIsMonotonic,
		); err != nil {
			return fmt.Errorf("appending metadata row: %w", err)
		}
	}
	if err := batch.Send(); err != nil {
		return fmt.Errorf("inserting metadata: %w", err)
	}
	return nil
}

func (s *ClickHouseMetricsStore) insertPoints(ctx context.Context, table string, rows []NumberPointRow) error {
	batch, err := s.conn.PrepareBatch(ctx, "INSERT INTO "+table)
	if err != nil {
		return fmt.Errorf("preparing %s batch: %w", table, err)
	}
	for _, r := range rows {
		if err := batch.Append(
			r.MetricHash,
			r.StartTimeUnix,
			r.TimeUnix,
			r.Value,
			r.Flags,
		); err != nil {
			return fmt.Errorf("appending %s row: %w", table, err)
		}
	}
	if err := batch.Send(); err != nil {
		return fmt.Errorf("inserting into %s: %w", table, err)
	}
	return nil
}

// Close closes the underlying ClickHouse connection.
func (s *ClickHouseMetricsStore) Close() error {
	return s.conn.Close()
}
