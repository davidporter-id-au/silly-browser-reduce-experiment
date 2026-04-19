package db

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	_ "github.com/marcboeker/go-duckdb"
)


// DB wraps a DuckDB connection used for reading remote Parquet metadata and
// running the server-side merge query.
// A single connection is used (MaxOpenConns=1) because DuckDB's in-memory mode
// does not support concurrent writers across separate connections.
type DB struct {
	conn *sql.DB
}

func New() (*DB, error) {
	conn, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, fmt.Errorf("open duckdb: %w", err)
	}
	conn.SetMaxOpenConns(1)
	if err := conn.Ping(); err != nil {
		conn.Close()
		return nil, fmt.Errorf("ping duckdb: %w", err)
	}

	// httpfs is required for reading remote Parquet metadata and for the
	// merge step if result files were stored remotely (currently local).
	if _, err := conn.Exec("INSTALL httpfs; LOAD httpfs;"); err != nil {
		conn.Close()
		return nil, fmt.Errorf("load httpfs: %w", err)
	}

	return &DB{conn: conn}, nil
}

func (d *DB) Close() error {
	return d.conn.Close()
}

// ParquetRowGroups reads the Parquet footer from a URL (via httpfs) and returns
// the row count for each row group in order. The length of the slice is the
// number of row groups; each value is the number of rows in that group.
// Callers can compute LIMIT/OFFSET values for browser-side partitioning from
// the cumulative sums of these counts.
func (d *DB) ParquetRowGroups(ctx context.Context, url string) ([]int64, error) {
	rows, err := d.conn.QueryContext(ctx, fmt.Sprintf(
		`SELECT row_group_id, MIN(row_group_num_rows) AS num_rows
		   FROM parquet_metadata('%s')
		  GROUP BY row_group_id
		  ORDER BY row_group_id`,
		escapePath(url),
	))
	if err != nil {
		return nil, fmt.Errorf("read parquet metadata from %s: %w", url, err)
	}
	defer rows.Close()

	var counts []int64
	for rows.Next() {
		var id int64
		var n int64
		if err := rows.Scan(&id, &n); err != nil {
			return nil, fmt.Errorf("scan parquet metadata: %w", err)
		}
		counts = append(counts, n)
	}
	return counts, rows.Err()
}

// CSVRowCount returns the total number of rows in a remote CSV file via httpfs.
func (d *DB) CSVRowCount(ctx context.Context, url string) (int64, error) {
	var count int64
	row := d.conn.QueryRowContext(ctx, fmt.Sprintf(
		"SELECT COUNT(*) FROM read_csv_auto('%s')", escapePath(url),
	))
	if err := row.Scan(&count); err != nil {
		return 0, fmt.Errorf("count rows in CSV %s: %w", url, err)
	}
	return count, nil
}

// escapePath replaces single quotes in paths/URLs to prevent SQL errors.
func escapePath(p string) string {
	return strings.ReplaceAll(p, "'", "''")
}
