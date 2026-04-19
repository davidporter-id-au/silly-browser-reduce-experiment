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
  // Unique view name per chunk so parallel executions do not clobber each other.
  const viewName = `partition_data_${chunkID.replace(/-/g, '_')}`;

  const conn = await db.connect();
  try {
    // Use a VIEW rather than a TABLE so no data is materialised into WASM memory.
    // DuckDB WASM's WebFileSystem does not implement truncateFile; materialising
    // large chunks as a TABLE can exhaust WASM memory, triggering a disk-spill
    // path that calls truncateFile and crashes the entire DuckDB instance.
    //
    // Each chunk gets a unique view name (keyed on chunkID) so that parallel
    // executions do not clobber each other's partition_data view.
    // The partition SQL is rewritten to reference this unique view name so the
    // caller-supplied SQL ("SELECT ... FROM partition_data") still works.
    const readFn = format === 'csv' ? 'read_csv_auto' : 'read_parquet';
    await conn.query(
      `CREATE OR REPLACE VIEW ${viewName} AS ` +
      `SELECT * FROM ${readFn}('${sourceURL}') LIMIT ${limit} OFFSET ${offset}`,
    );

    // Rewrite "partition_data" → unique view name in the caller's SQL.
    const rewrittenSQL = partitionSQL.replace(/\bpartition_data\b/g, viewName);

    await conn.query(
      `COPY (${rewrittenSQL}) TO '${outputFile}' (FORMAT PARQUET)`,
    );

    return await db.copyFileToBuffer(outputFile);
  } finally {
    // Drop view before closing connection so it is cleaned up even on error.
    try { await conn.query(`DROP VIEW IF EXISTS ${viewName}`); } catch { /* ignore */ }
    await conn.close();
    try { await db.dropFile(outputFile); } catch { /* ignore */ }
  }
}
