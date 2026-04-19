package db

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/marcboeker/go-duckdb"
)

// newTestDB opens a fresh in-memory DuckDB connection for test use.
// It does not load httpfs (not needed for local file paths).
func newTestDB(t *testing.T) *sql.DB {
	t.Helper()
	conn, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	conn.SetMaxOpenConns(1)
	if err := conn.Ping(); err != nil {
		conn.Close()
		t.Fatalf("ping duckdb: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// writeTempParquet creates a temporary Parquet file using DuckDB and returns
// its absolute path. The caller is responsible for cleanup (t.TempDir handles
// this automatically when dir is a t.TempDir()).
//
// The file contains `numRows` rows of a single INTEGER column named "id"
// with values 0 … numRows-1. The row_group_size parameter controls how many
// rows DuckDB packs into each Parquet row group.
func writeTempParquet(t *testing.T, conn *sql.DB, numRows int, rowGroupSize int) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "test.parquet")

	query := fmt.Sprintf(
		`COPY (SELECT range AS id FROM range(%d))
		 TO '%s' (FORMAT PARQUET, ROW_GROUP_SIZE %d)`,
		numRows,
		escapePath(path),
		rowGroupSize,
	)
	if _, err := conn.ExecContext(context.Background(), query); err != nil {
		t.Fatalf("write parquet: %v", err)
	}
	return path
}

// ---------------------------------------------------------------------------
// ParquetRowGroups tests
// ---------------------------------------------------------------------------

func TestParquetRowGroups(t *testing.T) {
	tests := []struct {
		name         string
		numRows      int
		rowGroupSize int
		wantGroups   int   // expected number of row groups
		wantTotal    int64 // expected sum of all row group counts
	}{
		{
			name:         "single row group",
			numRows:      100,
			rowGroupSize: 1000,
			wantGroups:   1,
			wantTotal:    100,
		},
		{
			name:         "exactly two row groups",
			numRows:      20000, // needs to be greater than 1.5K or something due to a quirk in how row_group_size has a floor value
			rowGroupSize: 10000,
			wantGroups:   2,
			wantTotal:    20000,
		},
		{
			name:         "three row groups, last partial",
			numRows:      25000,
			rowGroupSize: 10000,
			wantGroups:   3,
			wantTotal:    25000,
		},
		{
			name:         "five equal row groups",
			numRows:      50000,
			rowGroupSize: 10000,
			wantGroups:   5,
			wantTotal:    50000,
		},
		{
			name:         "single row",
			numRows:      1,
			rowGroupSize: 1000,
			wantGroups:   1,
			wantTotal:    1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := newTestDB(t)
			path := writeTempParquet(t, conn, tt.numRows, tt.rowGroupSize)

			d := &DB{conn: conn}
			groups, err := d.ParquetRowGroups(context.Background(), path)
			if err != nil {
				t.Fatalf("ParquetRowGroups: %v", err)
			}

			if len(groups) != tt.wantGroups {
				t.Errorf("len(groups) = %d, want %d", len(groups), tt.wantGroups)
			}

			var total int64
			for _, n := range groups {
				if n <= 0 {
					t.Errorf("row group has non-positive count: %d", n)
				}
				total += n
			}

			if total != tt.wantTotal {
				t.Errorf("sum of row groups = %d, want %d", total, tt.wantTotal)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// LIMIT/OFFSET correctness test
// ---------------------------------------------------------------------------

// TestLimitOffsetReturnsCorrectRows verifies that
// SELECT * FROM read_parquet(path) LIMIT N OFFSET M
// returns exactly the expected rows and no duplicates or gaps across all
// chunks.
func TestLimitOffsetReturnsCorrectRows(t *testing.T) {
	const totalRows = 250
	const rowGroupSize = 100
	const chunkSize = 80

	conn := newTestDB(t)
	path := writeTempParquet(t, conn, totalRows, rowGroupSize)

	// Build chunk offsets/limits the same way StartRun does.
	type chunk struct{ offset, limit int64 }
	var chunks []chunk
	for offset := int64(0); offset < totalRows; offset += chunkSize {
		limit := int64(chunkSize)
		if offset+limit > totalRows {
			limit = totalRows - offset
		}
		chunks = append(chunks, chunk{offset, limit})
	}

	// Collect all rows seen across all chunks; track for duplicates and gaps.
	seen := make(map[int64]bool, totalRows)

	for i, c := range chunks {
		query := fmt.Sprintf(
			"SELECT id FROM read_parquet('%s') ORDER BY id LIMIT %d OFFSET %d",
			escapePath(path), c.limit, c.offset,
		)
		rows, err := conn.QueryContext(context.Background(), query)
		if err != nil {
			t.Fatalf("chunk %d query failed: %v", i, err)
		}

		var chunkRows []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				t.Fatalf("scan chunk %d: %v", i, err)
			}
			chunkRows = append(chunkRows, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatalf("rows error chunk %d: %v", i, err)
		}

		// Verify chunk row count.
		if int64(len(chunkRows)) != c.limit {
			t.Errorf("chunk %d: got %d rows, want %d", i, len(chunkRows), c.limit)
		}

		for _, id := range chunkRows {
			if seen[id] {
				t.Errorf("duplicate row id=%d in chunk %d", id, i)
			}
			seen[id] = true
		}
	}

	// Every row 0 … totalRows-1 must appear exactly once.
	if len(seen) != totalRows {
		t.Errorf("total distinct rows seen = %d, want %d", len(seen), totalRows)
	}
	for id := int64(0); id < totalRows; id++ {
		if !seen[id] {
			t.Errorf("row id=%d not seen in any chunk", id)
		}
	}
}

// ---------------------------------------------------------------------------
// Aggregate-through-LIMIT regression test
// ---------------------------------------------------------------------------

// TestAggregateOnLimitedChunkDoesNotInflate verifies that COUNT(*) applied to
// a LIMIT/OFFSET range (via a subquery / VIEW) returns the chunk size, not the
// full-file row count. DuckDB does NOT push aggregates through a subquery LIMIT,
// so the VIEW approach used in engine.ts is correct and memory-safe.
//
// Also tests the TABLE form for comparison — both must return the chunk count.
func TestAggregateOnLimitedChunkDoesNotInflate(t *testing.T) {
	const totalRows = 500
	const chunkSize = 100

	conn := newTestDB(t)
	path := writeTempParquet(t, conn, totalRows, 200)

	for chunkIdx, offset := 0, int64(0); offset < totalRows; chunkIdx, offset = chunkIdx+1, offset+chunkSize {
		limit := int64(chunkSize)
		if offset+limit > totalRows {
			limit = totalRows - offset
		}

		// Subquery form (mirrors what a VIEW expands to).
		subquery := fmt.Sprintf(
			"SELECT COUNT(*) FROM (SELECT * FROM read_parquet('%s') LIMIT %d OFFSET %d)",
			escapePath(path), limit, offset,
		)
		row := conn.QueryRowContext(context.Background(), subquery)
		var got int64
		if err := row.Scan(&got); err != nil {
			t.Fatalf("chunk %d subquery scan: %v", chunkIdx, err)
		}
		if got != limit {
			t.Errorf("chunk %d (offset=%d limit=%d): COUNT via subquery = %d, want %d (full file count would be %d)",
				chunkIdx, offset, limit, got, limit, totalRows)
		}

		// Table form (materialized — kept for comparison; engine.ts uses VIEW instead).
		if _, err := conn.ExecContext(context.Background(), fmt.Sprintf(
			"CREATE OR REPLACE TABLE partition_data AS SELECT * FROM read_parquet('%s') LIMIT %d OFFSET %d",
			escapePath(path), limit, offset,
		)); err != nil {
			t.Fatalf("chunk %d create table: %v", chunkIdx, err)
		}
		row = conn.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM partition_data")
		if err := row.Scan(&got); err != nil {
			t.Fatalf("chunk %d table scan: %v", chunkIdx, err)
		}
		if got != limit {
			t.Errorf("chunk %d (offset=%d limit=%d): COUNT via table = %d, want %d",
				chunkIdx, offset, limit, got, limit)
		}
	}
	if _, err := conn.ExecContext(context.Background(), "DROP TABLE IF EXISTS partition_data"); err != nil {
		t.Logf("cleanup: %v", err)
	}
}

// ---------------------------------------------------------------------------
// escapePath (re-exported via test access to internal helper)
// ---------------------------------------------------------------------------

// TestEscapePath verifies that single quotes in paths are doubled.
func TestEscapePath(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"normal/path.parquet", "normal/path.parquet"},
		{"path with 'quotes'.parquet", "path with ''quotes''.parquet"},
		{"no-special-chars", "no-special-chars"},
		{"it's a 'test'", "it''s a ''test''"},
	}
	for _, tt := range tests {
		got := escapePath(tt.input)
		if got != tt.want {
			t.Errorf("escapePath(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}

// ---------------------------------------------------------------------------
// CSVRowCount smoke test (uses a local temp CSV, not httpfs)
// ---------------------------------------------------------------------------

// TestCSVRowCountLocal writes a small CSV to a temp file and confirms that
// CSVRowCount returns the correct number of data rows.
func TestCSVRowCountLocal(t *testing.T) {
	dir := t.TempDir()
	csvPath := filepath.Join(dir, "data.csv")

	// Write 7 data rows (plus a header).
	content := "id,name\n1,alice\n2,bob\n3,carol\n4,dave\n5,eve\n6,frank\n7,grace\n"
	if err := os.WriteFile(csvPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write csv: %v", err)
	}

	conn := newTestDB(t)
	d := &DB{conn: conn}

	count, err := d.CSVRowCount(context.Background(), csvPath)
	if err != nil {
		t.Fatalf("CSVRowCount: %v", err)
	}
	if count != 7 {
		t.Errorf("CSVRowCount = %d, want 7", count)
	}
}
