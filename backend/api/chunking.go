package api

import "distributed-browser-execution/backend/coordinator"

// chunkSpecs converts a totalRows count and a chunkSize into a slice of
// ChunkSpec values with correct LIMIT/OFFSET pairs. The sourceURL and format
// fields are left empty; callers fill them in after the fact.
//
// Invariants guaranteed by this function:
//   - len(result) == ceil(totalRows / chunkSize)  (0 when totalRows == 0)
//   - specs[i].Offset == i * chunkSize
//   - specs[i].Limit == chunkSize for all but the last spec
//   - specs[last].Limit == totalRows % chunkSize  (or chunkSize when evenly divisible)
//   - sum of all Limits == totalRows
//   - no gaps, no overlaps
func chunkSpecs(totalRows, chunkSize int64) []coordinator.ChunkSpec {
	if totalRows <= 0 || chunkSize <= 0 {
		return nil
	}
	var specs []coordinator.ChunkSpec
	for offset := int64(0); offset < totalRows; offset += chunkSize {
		limit := chunkSize
		if offset+limit > totalRows {
			limit = totalRows - offset
		}
		specs = append(specs, coordinator.ChunkSpec{
			Offset: offset,
			Limit:  limit,
		})
	}
	return specs
}
