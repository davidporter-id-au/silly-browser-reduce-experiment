package api

import (
	"testing"

	"distributed-browser-execution/backend/coordinator"
)

// ---------------------------------------------------------------------------
// detectFormat tests
// ---------------------------------------------------------------------------

func TestDetectFormat(t *testing.T) {
	tests := []struct {
		name     string
		rawURL   string
		expected string
	}{
		{
			name:     "plain parquet extension",
			rawURL:   "https://example.com/data/file.parquet",
			expected: "parquet",
		},
		{
			name:     "plain csv extension",
			rawURL:   "https://example.com/data/file.csv",
			expected: "csv",
		},
		{
			name:     "gzipped csv extension",
			rawURL:   "https://example.com/data/file.csv.gz",
			expected: "csv",
		},
		{
			name:     "parquet URL with query string",
			rawURL:   "https://example.com/data/file.parquet?token=abc123&v=2",
			expected: "parquet",
		},
		{
			name:     "csv URL with query string",
			rawURL:   "https://example.com/data/file.csv?download=1",
			expected: "csv",
		},
		{
			name:     "csv.gz URL with query string",
			rawURL:   "https://example.com/data/file.csv.gz?sig=xyz",
			expected: "csv",
		},
		{
			name:     "unknown extension defaults to parquet",
			rawURL:   "https://example.com/data/file.dat",
			expected: "parquet",
		},
		{
			name:     "no extension defaults to parquet",
			rawURL:   "https://example.com/data/myfile",
			expected: "parquet",
		},
		{
			name:     "uppercase CSV extension is treated as csv",
			rawURL:   "https://example.com/data/FILE.CSV",
			expected: "csv",
		},
		{
			name:     "uppercase PARQUET extension defaults to parquet",
			rawURL:   "https://example.com/data/FILE.PARQUET",
			expected: "parquet",
		},
		{
			name:     "path component contains csv but file is parquet",
			rawURL:   "https://example.com/csv-data/results.parquet",
			expected: "parquet",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := detectFormat(tt.rawURL)
			if got != tt.expected {
				t.Errorf("detectFormat(%q) = %q, want %q", tt.rawURL, got, tt.expected)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// chunkSpecs tests
// ---------------------------------------------------------------------------

func TestChunkSpecs(t *testing.T) {
	tests := []struct {
		name          string
		totalRows     int64
		chunkSize     int64
		wantCount     int
		wantOffsets   []int64
		wantLimits    []int64
	}{
		{
			name:        "exactly divisible — 1000 rows chunk 200",
			totalRows:   1000,
			chunkSize:   200,
			wantCount:   5,
			wantOffsets: []int64{0, 200, 400, 600, 800},
			wantLimits:  []int64{200, 200, 200, 200, 200},
		},
		{
			name:        "not divisible — 1050 rows chunk 200",
			totalRows:   1050,
			chunkSize:   200,
			wantCount:   6,
			wantOffsets: []int64{0, 200, 400, 600, 800, 1000},
			wantLimits:  []int64{200, 200, 200, 200, 200, 50},
		},
		{
			name:        "single chunk — total less than chunkSize",
			totalRows:   150,
			chunkSize:   200,
			wantCount:   1,
			wantOffsets: []int64{0},
			wantLimits:  []int64{150},
		},
		{
			name:        "single chunk — total exactly equals chunkSize",
			totalRows:   200,
			chunkSize:   200,
			wantCount:   1,
			wantOffsets: []int64{0},
			wantLimits:  []int64{200},
		},
		{
			name:        "multiple row groups summing to total — 1000 rows chunk 500",
			// Parquet row groups [300, 400, 300] → totalRows = 1000
			totalRows:   1000,
			chunkSize:   500,
			wantCount:   2,
			wantOffsets: []int64{0, 500},
			wantLimits:  []int64{500, 500},
		},
		{
			name:        "row groups not aligned to chunks — 700 rows chunk 500",
			// Parquet row groups [300, 400] → totalRows = 700, chunkSize 500
			totalRows:   700,
			chunkSize:   500,
			wantCount:   2,
			wantOffsets: []int64{0, 500},
			wantLimits:  []int64{500, 200},
		},
		{
			name:        "single row",
			totalRows:   1,
			chunkSize:   200,
			wantCount:   1,
			wantOffsets: []int64{0},
			wantLimits:  []int64{1},
		},
		{
			name:        "chunkSize larger than totalRows",
			totalRows:   42,
			chunkSize:   10000,
			wantCount:   1,
			wantOffsets: []int64{0},
			wantLimits:  []int64{42},
		},
		{
			name:      "zero totalRows returns nil",
			totalRows: 0,
			chunkSize: 200,
			wantCount: 0,
		},
		{
			name:        "chunk size of 1 — every row is its own chunk",
			totalRows:   5,
			chunkSize:   1,
			wantCount:   5,
			wantOffsets: []int64{0, 1, 2, 3, 4},
			wantLimits:  []int64{1, 1, 1, 1, 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			specs := chunkSpecs(tt.totalRows, tt.chunkSize)

			// Correct number of specs.
			if len(specs) != tt.wantCount {
				t.Fatalf("len(specs) = %d, want %d", len(specs), tt.wantCount)
			}

			// Per-spec offset and limit checks.
			for i, s := range specs {
				if s.Offset != tt.wantOffsets[i] {
					t.Errorf("specs[%d].Offset = %d, want %d", i, s.Offset, tt.wantOffsets[i])
				}
				if s.Limit != tt.wantLimits[i] {
					t.Errorf("specs[%d].Limit = %d, want %d", i, s.Limit, tt.wantLimits[i])
				}
			}

			// No gaps and no overlaps: sum of limits must equal totalRows.
			assertNoGapsOrOverlaps(t, specs, tt.totalRows)
		})
	}
}

// assertNoGapsOrOverlaps verifies that:
//   - specs are ordered by offset
//   - each spec starts exactly where the previous one ended
//   - the sum of all limits equals totalRows
func assertNoGapsOrOverlaps(t *testing.T, specs []coordinator.ChunkSpec, totalRows int64) {
	t.Helper()

	var sumLimits int64
	for i, s := range specs {
		sumLimits += s.Limit

		wantOffset := int64(i) * specs[0].Limit // only valid when chunkSize is uniform
		_ = wantOffset                           // checked per-spec in the caller

		if i > 0 {
			prev := specs[i-1]
			expectedOffset := prev.Offset + prev.Limit
			if s.Offset != expectedOffset {
				t.Errorf("gap/overlap at specs[%d]: expected offset %d, got %d (prev end = %d)",
					i, expectedOffset, s.Offset, expectedOffset)
			}
		}
	}

	if sumLimits != totalRows {
		t.Errorf("sum of limits = %d, want %d (totalRows)", sumLimits, totalRows)
	}
}

// ---------------------------------------------------------------------------
// Parquet row-group → chunkSpecs integration (pure math, no I/O)
// ---------------------------------------------------------------------------

// TestChunkSpecsFromRowGroups exercises the same summation logic that StartRun
// uses for Parquet files: sum the row-group counts, then call chunkSpecs.
func TestChunkSpecsFromRowGroups(t *testing.T) {
	tests := []struct {
		name        string
		rowGroups   []int64
		chunkSize   int64
		wantCount   int
		wantOffsets []int64
		wantLimits  []int64
	}{
		{
			name:        "three groups 300+400+300, chunk 500",
			rowGroups:   []int64{300, 400, 300},
			chunkSize:   500,
			wantCount:   2,
			wantOffsets: []int64{0, 500},
			wantLimits:  []int64{500, 500},
		},
		{
			name:        "two groups 300+400, chunk 500",
			rowGroups:   []int64{300, 400},
			chunkSize:   500,
			wantCount:   2,
			wantOffsets: []int64{0, 500},
			wantLimits:  []int64{500, 200},
		},
		{
			name:        "single group smaller than chunk",
			rowGroups:   []int64{100},
			chunkSize:   500,
			wantCount:   1,
			wantOffsets: []int64{0},
			wantLimits:  []int64{100},
		},
		{
			name:        "groups already evenly divisible by chunk",
			rowGroups:   []int64{250, 250, 500},
			chunkSize:   500,
			wantCount:   2,
			wantOffsets: []int64{0, 500},
			wantLimits:  []int64{500, 500},
		},
		{
			name:        "many small groups, chunk crosses group boundaries",
			rowGroups:   []int64{100, 100, 100, 100, 100},
			chunkSize:   200,
			wantCount:   3,
			wantOffsets: []int64{0, 200, 400},
			wantLimits:  []int64{200, 200, 100},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Replicate the summation in StartRun.
			var totalRows int64
			for _, n := range tt.rowGroups {
				totalRows += n
			}

			specs := chunkSpecs(totalRows, tt.chunkSize)

			if len(specs) != tt.wantCount {
				t.Fatalf("len(specs) = %d, want %d", len(specs), tt.wantCount)
			}

			for i, s := range specs {
				if s.Offset != tt.wantOffsets[i] {
					t.Errorf("specs[%d].Offset = %d, want %d", i, s.Offset, tt.wantOffsets[i])
				}
				if s.Limit != tt.wantLimits[i] {
					t.Errorf("specs[%d].Limit = %d, want %d", i, s.Limit, tt.wantLimits[i])
				}
			}

			assertNoGapsOrOverlaps(t, specs, totalRows)
		})
	}
}
