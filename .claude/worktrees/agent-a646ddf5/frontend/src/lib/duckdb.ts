import * as duckdb from '@duckdb/duckdb-wasm';
import duckdbMvpWasm from '@duckdb/duckdb-wasm/dist/duckdb-mvp.wasm?url';
import duckdbEhWasm from '@duckdb/duckdb-wasm/dist/duckdb-eh.wasm?url';
import mvpWorkerUrl from '@duckdb/duckdb-wasm/dist/duckdb-browser-mvp.worker.js?url';
import ehWorkerUrl from '@duckdb/duckdb-wasm/dist/duckdb-browser-eh.worker.js?url';

const BUNDLES: duckdb.DuckDBBundles = {
  mvp: { mainModule: duckdbMvpWasm, mainWorker: mvpWorkerUrl },
  eh:  { mainModule: duckdbEhWasm,  mainWorker: ehWorkerUrl  },
};

let _db: duckdb.AsyncDuckDB | null = null;

/**
 * Initialise DuckDB WASM and load the httpfs extension.
 * Safe to call multiple times; returns the cached instance after the first
 * successful call.
 */
export async function initDuckDB(): Promise<duckdb.AsyncDuckDB> {
  if (_db) return _db;

  const bundle = await duckdb.selectBundle(BUNDLES);
  const worker = new Worker(bundle.mainWorker!);
  const logger = new duckdb.ConsoleLogger(duckdb.LogLevel.WARNING);
  const db = new duckdb.AsyncDuckDB(logger, worker);
  await db.instantiate(bundle.mainModule, bundle.pthreadWorker);

  // httpfs enables reading Parquet files directly from HTTP/HTTPS URLs.
  const conn = await db.connect();
  try {
    await conn.query('INSTALL httpfs; LOAD httpfs;');
  } finally {
    await conn.close();
  }

  _db = db;
  return db;
}
