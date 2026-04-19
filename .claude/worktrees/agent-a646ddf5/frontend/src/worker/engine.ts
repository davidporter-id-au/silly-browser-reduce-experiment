import * as duckdb from '@duckdb/duckdb-wasm';

// Re-export shared initialiser so existing callers (worker/main.ts) keep working.
export { initDuckDB } from '../lib/duckdb';

/**
 * Execute partition_sql against one chunk of a remote data file and return
 * the result serialised as a Parquet buffer for upload.
 *
 * For Parquet: httpfs fetches only the specified row group's bytes via HTTP
 * range requests — no full-file download required.
 *
 * For CSV: reads the file with LIMIT/OFFSET to select the assigned row range.
 * The source URL must serve CORS headers permitting the worker page's origin.
 *
 * The partition SQL must reference the virtual table "partition_data".
 */
export async function runPartition(
  db: duckdb.AsyncDuckDB,
  chunkID: string,
  sourceURL: string,
  format: string,
  offset: number,
  limit: number,
  partitionSQL: string,
): Promise<Uint8Array> {
  const outputFile = `result_${chunkID}.parquet`;

  const conn = await db.connect();
  try {
    // Use a VIEW rather than a TABLE so no data is materialised into WASM memory.
    // DuckDB WASM's WebFileSystem does not implement truncateFile; materialising
    // large chunks as a TABLE can exhaust WASM memory, triggering a disk-spill
    // path that calls truncateFile and crashes the entire DuckDB instance.
    //
    // The VIEW approach is safe because the serial queue in main.ts guarantees
    // only one chunk is processed at a time, so partition_data is never
    // clobbered by a concurrent assignment. The prior undercounting was caused
    // by that concurrency bug, not by optimizer pushthrough on the VIEW.
    const readFn = format === 'csv' ? 'read_csv_auto' : 'read_parquet';
    await conn.query(
      `CREATE OR REPLACE VIEW partition_data AS ` +
      `SELECT * FROM ${readFn}('${sourceURL}') LIMIT ${limit} OFFSET ${offset}`,
    );

    await conn.query(
      `COPY (${partitionSQL}) TO '${outputFile}' (FORMAT PARQUET)`,
    );

    return await db.copyFileToBuffer(outputFile);
  } finally {
    await conn.close();
    try { await db.dropFile(outputFile); } catch { /* ignore */ }
  }
}
