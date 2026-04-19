import type { AsyncDuckDB } from '@duckdb/duckdb-wasm';
import { initDuckDB } from '../lib/duckdb';

const API_BASE = import.meta.env.VITE_API_BASE || '';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

interface CreateSessionResponse {
  session_id: string;
}

interface StartRunResponse {
  session_id: string;
  run_number: number;
}

interface ProgressEvent {
  type: 'partition_complete' | 'merge_ready' | 'run_failed' | 'run_cancelled' | 'error' | 'workers_updated';
  run_number?: number;
  completed?: number;
  total?: number;
  error?: string;
  worker_count?: number;
}

// ---------------------------------------------------------------------------
// Elements
// ---------------------------------------------------------------------------

const createSessionBtn      = document.getElementById('create-session-btn')    as HTMLButtonElement;
const chunkSizeInput        = document.getElementById('chunk-size-input')       as HTMLInputElement;
const sessionCreateSection  = document.getElementById('session-create-section') as HTMLElement;
const sessionInfoSection    = document.getElementById('session-info-section')   as HTMLElement;
const sessionIdDisplay      = document.getElementById('session-id-display')     as HTMLElement;
const workerUrlEl           = document.getElementById('worker-url')             as HTMLElement;
const copyBtn               = document.getElementById('copy-btn')               as HTMLButtonElement;
const runSection            = document.getElementById('run-section')            as HTMLElement;
const runForm               = document.getElementById('run-form')               as HTMLFormElement;
const datasetUrls           = document.getElementById('dataset-urls')           as HTMLTextAreaElement;
const partitionSQL          = document.getElementById('partition-sql')          as HTMLTextAreaElement;
const mergeSQL              = document.getElementById('merge-sql')              as HTMLTextAreaElement;
const submitBtn             = document.getElementById('submit-btn')             as HTMLButtonElement;
const cancelRunBtn          = document.getElementById('cancel-run-btn')         as HTMLButtonElement;
const statusSection         = document.getElementById('status-section')         as HTMLElement;
const statusMsg             = document.getElementById('status-msg')             as HTMLElement;
const progressFill          = document.getElementById('progress-fill')          as HTMLElement;
const progressLabel         = document.getElementById('progress-label')         as HTMLElement;
const workerCountEl         = document.getElementById('worker-count')           as HTMLElement;
const downloadSection       = document.getElementById('download-section')       as HTMLElement;
const downloadLink          = document.getElementById('download-link')          as HTMLAnchorElement;
const resultsSection        = document.getElementById('results-section')        as HTMLElement;
const resultsTableContainer = document.getElementById('results-table-container') as HTMLElement;
const resultsRowCount       = document.getElementById('results-row-count')      as HTMLElement;

// ---------------------------------------------------------------------------
// URL parameter prefill — ?dataset_urls=...&partition_sql=...&merge_sql=...
// dataset_urls may be repeated (?dataset_urls=url1&dataset_urls=url2) or
// comma-separated (?dataset_urls=url1,url2).
// ---------------------------------------------------------------------------

{
  const p = new URLSearchParams(window.location.search);
  const urls = p.getAll('dataset_urls').flatMap(v => v.split(',').map(s => s.trim())).filter(Boolean);
  if (urls.length)        datasetUrls.value  = urls.join('\n');
  if (p.get('partition_sql')) partitionSQL.value = p.get('partition_sql')!;
  if (p.get('merge_sql'))     mergeSQL.value     = p.get('merge_sql')!;
}

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

let sessionID = '';
let currentRunNumber = 0;
let currentMergeSQL = '';
let duckDB: AsyncDuckDB | null = null;
let currentDownloadUrl: string | null = null;

// Track chunk arrivals per run: runNumber → Set of received chunk IDs
const receivedChunks = new Map<number, Set<string>>();
// Track expected total per run: runNumber → total (set when merge_ready fires)
const runTotals = new Map<number, number>();

// ---------------------------------------------------------------------------
// DuckDB WASM — lazy initialisation
// ---------------------------------------------------------------------------

async function getDB(): Promise<AsyncDuckDB> {
  if (!duckDB) {
    duckDB = await initDuckDB();
  }
  return duckDB;
}

// ---------------------------------------------------------------------------
// OPFS helpers
// ---------------------------------------------------------------------------

async function opfsRoot(): Promise<FileSystemDirectoryHandle> {
  return navigator.storage.getDirectory();
}

async function writeOPFS(name: string, data: Uint8Array): Promise<void> {
  const root = await opfsRoot();
  const fh = await root.getFileHandle(name, { create: true });
  const writable = await fh.createWritable();
  await writable.write(data);
  await writable.close();
}

async function readOPFS(name: string): Promise<Uint8Array> {
  const root = await opfsRoot();
  const fh = await root.getFileHandle(name);
  const file = await fh.getFile();
  const buf = await file.arrayBuffer();
  return new Uint8Array(buf);
}

async function deleteOPFS(name: string): Promise<void> {
  try {
    const root = await opfsRoot();
    await root.removeEntry(name);
  } catch {
    // Ignore — file may already be gone.
  }
}

// ---------------------------------------------------------------------------
// Binary chunk result handling
// ---------------------------------------------------------------------------

async function handleChunkResult(buf: ArrayBuffer): Promise<void> {
  // Frame format: [36 bytes: chunk UUID ASCII] [remaining: Parquet bytes]
  const chunkId = new TextDecoder().decode(buf.slice(0, 36)).trimEnd();
  const parquetBytes = new Uint8Array(buf.slice(36));

  // Persist to OPFS so the merge step can read it.
  await writeOPFS(chunkId + '.parquet', parquetBytes);

  // Track per-run receipt.
  if (!receivedChunks.has(currentRunNumber)) {
    receivedChunks.set(currentRunNumber, new Set());
  }
  const set = receivedChunks.get(currentRunNumber)!;
  set.add(chunkId);

  // Check if we have all chunks for this run (total known from merge_ready).
  const total = runTotals.get(currentRunNumber);
  if (total !== undefined && set.size >= total) {
    const chunkIds = Array.from(set);
    await runClientMerge(currentRunNumber, chunkIds, currentMergeSQL);
  }
}

// ---------------------------------------------------------------------------
// Client-side merge using DuckDB WASM
// ---------------------------------------------------------------------------

async function runClientMerge(runNumber: number, chunkIds: string[], sql: string): Promise<void> {
  setStatus(`Running merge query locally in your browser across ${chunkIds.length} partial results…`, 'merging');

  try {
    const db = await getDB();

    // Register each partial Parquet file with DuckDB.
    for (const id of chunkIds) {
      const data = await readOPFS(id + '.parquet');
      await db.registerFileBuffer(id + '.parquet', data);
    }

    // Build a UNION ALL view over all partial results.
    const unionParts = chunkIds.map(id => `SELECT * FROM read_parquet('${id}.parquet')`);
    const unionSQL = unionParts.join(' UNION ALL ');

    let queryResult: any;
    const conn = await db.connect();
    try {
      await conn.query(`CREATE OR REPLACE VIEW partial_results AS ${unionSQL}`);
      // Run the merge SQL directly to get Arrow data for display, then COPY to
      // produce the download file. Reading back from the written parquet file in
      // a new connection is unreliable in DuckDB WASM's in-memory VFS.
      queryResult = await conn.query(sql);
      await conn.query(`COPY (${sql}) TO 'final_result.parquet' (FORMAT PARQUET)`);
    } finally {
      await conn.close();
    }

    renderResultTable(queryResult);

    // Retrieve the result buffer.
    const resultBuf = await db.copyFileToBuffer('final_result.parquet');
    const blob = new Blob([resultBuf], { type: 'application/octet-stream' });

    // Revoke the previous download URL if one exists.
    if (currentDownloadUrl) {
      URL.revokeObjectURL(currentDownloadUrl);
    }
    currentDownloadUrl = URL.createObjectURL(blob);
    const filename = `result-run-${runNumber}.parquet`;

    // Show the persistent download button.
    downloadLink.href = currentDownloadUrl;
    downloadLink.download = filename;
    downloadSection.style.display = 'block';

    // Also attempt an automatic download so the user doesn't have to click.
    const a = document.createElement('a');
    a.href = currentDownloadUrl;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);

    setStatus(`Run ${runNumber} complete — result ready to download`, 'success');
    setProgress(chunkIds.length, chunkIds.length);
    submitBtn.disabled = false;
    cancelRunBtn.style.display = 'none';
    cancelRunBtn.disabled = false;

    // Clean up OPFS partial files and DuckDB registered files.
    for (const id of chunkIds) {
      await deleteOPFS(id + '.parquet');
      try { await db.dropFile(id + '.parquet'); } catch { /* ignore */ }
    }
    try { await db.dropFile('final_result.parquet'); } catch { /* ignore */ }

  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    setStatus(`Run ${runNumber} merge failed: ${msg}`, 'error');
    submitBtn.disabled = false;
    cancelRunBtn.style.display = 'none';
    cancelRunBtn.disabled = false;
  }
}

// ---------------------------------------------------------------------------
// Result table rendering
// ---------------------------------------------------------------------------

// eslint-disable-next-line @typescript-eslint/no-explicit-any
function renderResultTable(result: any): void {
  resultsTableContainer.innerHTML = '';

  const fields = result.schema.fields as Array<{ name: string }>;

  const table = document.createElement('table');

  // thead
  const thead = table.createTHead();
  const headerRow = thead.insertRow();
  for (const field of fields) {
    const th = document.createElement('th');
    th.textContent = field.name;
    headerRow.appendChild(th);
  }

  // tbody — iterate RecordBatches and read column vectors directly.
  // Arrow StructRow proxy access via row[fieldName] is unreliable in DuckDB WASM;
  // batch.getChildAt(colIndex).get(rowIndex) is the correct low-level API.
  const tbody = table.createTBody();
  for (const batch of result.batches) {
    for (let i = 0; i < batch.numRows; i++) {
      const tr = tbody.insertRow();
      for (let j = 0; j < fields.length; j++) {
        const td = tr.insertCell();
        const val = batch.getChildAt(j)?.get(i);
        td.textContent = val === null || val === undefined ? '' : String(val);
      }
    }
  }

  resultsTableContainer.appendChild(table);
  resultsRowCount.textContent = `${result.numRows} rows`;
  resultsSection.style.display = 'block';
}

// ---------------------------------------------------------------------------
// Session creation
// ---------------------------------------------------------------------------

createSessionBtn.addEventListener('click', async () => {
  createSessionBtn.disabled = true;
  try {
    const chunkSizeVal = parseInt(chunkSizeInput.value, 10);
    const body: Record<string, number> = {};
    if (!isNaN(chunkSizeVal) && chunkSizeVal > 0) {
      body.chunk_size = chunkSizeVal;
    }
    const resp = await fetch(`${API_BASE}/sessions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    if (!resp.ok) {
      const text = await resp.text();
      throw new Error(`${resp.status}: ${text.trim()}`);
    }
    const { session_id }: CreateSessionResponse = await resp.json();
    sessionID = session_id;

    sessionIdDisplay.textContent = session_id;
    const workerUrl = `${location.origin}/worker/index.html?session=${encodeURIComponent(session_id)}`;
    workerUrlEl.textContent = workerUrl;

    sessionCreateSection.style.display = 'none';
    sessionInfoSection.style.display = 'block';
    runSection.style.display = 'block';

    openSessionWS();
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    alert(`Failed to create session: ${msg}`);
    createSessionBtn.disabled = false;
  }
});

copyBtn.addEventListener('click', () => {
  navigator.clipboard.writeText(workerUrlEl.textContent ?? '').then(() => {
    copyBtn.textContent = 'Copied!';
    setTimeout(() => { copyBtn.textContent = 'Copy'; }, 1500);
  });
});

cancelRunBtn.addEventListener('click', async () => {
  if (!sessionID || !currentRunNumber) return;
  cancelRunBtn.disabled = true;
  try {
    const resp = await fetch(`${API_BASE}/sessions/${sessionID}/runs/${currentRunNumber}/cancel`, { method: 'POST' });
    if (!resp.ok) {
      const text = await resp.text();
      throw new Error(`${resp.status}: ${text.trim()}`);
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    setStatus(`Cancel failed: ${msg}`, 'error');
    cancelRunBtn.disabled = false;
  }
});

// ---------------------------------------------------------------------------
// Session WebSocket — streams events and binary chunk results
// ---------------------------------------------------------------------------

function openSessionWS() {
  const url = `${(API_BASE || `${location.protocol}//${location.host}`).replace(/^http/, 'ws')}/ws/sessions/${sessionID}`;
  const ws    = new WebSocket(url);

  // Request binary frames as ArrayBuffer (not Blob) for easier slicing.
  ws.binaryType = 'arraybuffer';

  ws.onmessage = (event: MessageEvent) => {
    // Binary frame → chunk result data.
    if (event.data instanceof ArrayBuffer) {
      handleChunkResult(event.data).catch((err) => {
        console.error('handleChunkResult error:', err);
      });
      return;
    }

    // Text frame → JSON coordinator event.
    let msg: ProgressEvent;
    try {
      msg = JSON.parse(event.data as string);
    } catch {
      return;
    }

    // Only filter run-specific events to the currently watched run.
    if (msg.type !== 'workers_updated' && msg.run_number !== undefined && msg.run_number !== currentRunNumber) {
      return;
    }

    switch (msg.type) {
      case 'workers_updated':
        workerCountEl.textContent = String(msg.worker_count ?? 0);
        break;

      case 'partition_complete':
        setStatus(`Run ${msg.run_number} — ${msg.completed} of ${msg.total} chunks uploaded`);
        setProgress(msg.completed ?? 0, msg.total ?? 0);
        break;

      case 'merge_ready': {
        // Server has received all chunk uploads. Record total so we know when
        // all binary frames have also arrived. Merge triggers when both conditions
        // are satisfied (in handleChunkResult).
        const runNum = msg.run_number ?? currentRunNumber;
        const total  = msg.total ?? 0;
        runTotals.set(runNum, total);

        // It's possible all binary frames already arrived before this event.
        const received = receivedChunks.get(runNum);
        if (received && received.size >= total) {
          const chunkIds = Array.from(received);
          runClientMerge(runNum, chunkIds, currentMergeSQL).catch(console.error);
        } else {
          setStatus(`Run ${runNum} — waiting for ${total} partial results to arrive…`);
        }
        break;
      }

      case 'run_cancelled':
        setStatus(`Run ${msg.run_number} cancelled`);
        submitBtn.disabled = false;
        cancelRunBtn.style.display = 'none';
        cancelRunBtn.disabled = false;
        break;

      case 'run_failed':
        setStatus(`Run ${msg.run_number} failed: ${msg.error ?? 'unknown error'}`, 'error');
        submitBtn.disabled = false;
        cancelRunBtn.style.display = 'none';
        cancelRunBtn.disabled = false;
        break;

      case 'error':
        setStatus(`Error: ${msg.error ?? 'unknown'}`, 'error');
        break;
    }
  };

  ws.onerror = () => setStatus('Lost connection to coordinator', 'error');

  ws.onclose = () => {
    // Reconnect after a short delay.
    setTimeout(() => openSessionWS(), 3_000);
  };
}

// ---------------------------------------------------------------------------
// Progress helpers
// ---------------------------------------------------------------------------

function setStatus(msg: string, cls: '' | 'error' | 'success' | 'merging' = '') {
  statusMsg.textContent = msg;
  statusMsg.className = 'status-msg ' + cls;
}

function setProgress(completed: number, total: number) {
  const pct = total > 0 ? Math.round((completed / total) * 100) : 0;
  progressFill.style.width = `${pct}%`;
  progressLabel.textContent = `${completed} / ${total} chunks complete`;
}

// ---------------------------------------------------------------------------
// Run submission
// ---------------------------------------------------------------------------

runForm.addEventListener('submit', async (e) => {
  e.preventDefault();

  if (!sessionID) {
    alert('Create a session first.');
    return;
  }

  submitBtn.disabled = true;
  statusSection.style.display = 'block';
  setStatus('Submitting run…');
  setProgress(0, 0);

  // Clear any previous download and results.
  downloadSection.style.display = 'none';
  resultsSection.style.display = 'none';
  resultsTableContainer.innerHTML = '';
  if (currentDownloadUrl) {
    URL.revokeObjectURL(currentDownloadUrl);
    currentDownloadUrl = null;
  }

  const mergeSQLValue = mergeSQL.value.trim();

  try {
    const resp = await fetch(`${API_BASE}/sessions/${sessionID}/runs`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        dataset_urls:  datasetUrls.value.split('\n').map(s => s.trim()).filter(Boolean),
        partition_sql: partitionSQL.value.trim(),
        merge_sql:     mergeSQLValue,
      }),
    });

    if (!resp.ok) {
      const text = await resp.text();
      throw new Error(`${resp.status}: ${text.trim()}`);
    }

    const { run_number }: StartRunResponse = await resp.json();
    currentRunNumber = run_number;
    currentMergeSQL  = mergeSQLValue;

    // Reset per-run tracking state.
    receivedChunks.set(run_number, new Set());
    runTotals.delete(run_number);

    setStatus(`Run ${run_number} submitted — waiting for volunteers`);
    cancelRunBtn.style.display = 'block';
    cancelRunBtn.disabled = false;

    // Warm up DuckDB WASM in the background so the merge is faster when it starts.
    getDB().catch(console.error);

  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    setStatus(`Submission failed: ${msg}`, 'error');
    submitBtn.disabled = false;
  }
});
