import type { AsyncDuckDB } from '@duckdb/duckdb-wasm';
import { initDuckDB, runPartition } from './engine';

// ---------------------------------------------------------------------------
// Types matching the backend coordinator wire format
// ---------------------------------------------------------------------------

interface ChunkAssignment {
  type: 'assign';
  chunk_id: string;
  job_id: string;       // run UUID
  session_id: string;
  run_number: number;
  partition_sql: string;
  source_url: string;   // researcher-provided URL; fetch directly, not via coordinator
  format: string;       // "parquet" | "csv"
  offset: number;       // row offset within the source file
  limit: number;        // number of rows to process
  upload_path: string;  // e.g. /chunks/{chunkID}/result
}

// ---------------------------------------------------------------------------
// Mode
// ---------------------------------------------------------------------------

type Mode = 'auto' | 'confirm';

// ---------------------------------------------------------------------------
// UI element references
// ---------------------------------------------------------------------------

const modeSelectionEl  = document.getElementById('mode-selection')!;
const workerContentEl  = document.getElementById('worker-content')!;
const modeBadge        = document.getElementById('mode-badge')!;
const btnAuto          = document.getElementById('btn-auto')!;
const btnConfirm       = document.getElementById('btn-confirm')!;

const dot              = document.getElementById('dot')!;
const statusText       = document.getElementById('status-text')!;
const completedEl      = document.getElementById('completed')!;
const currentChunk     = document.getElementById('current-chunk')!;
const logEl            = document.getElementById('log')!;
const sessionIdDisplay = document.getElementById('session-id-display')!;
const runNumberDisplay = document.getElementById('run-number-display')!;

const queryPromptEl    = document.getElementById('query-prompt')!;
const querySqlEl       = document.getElementById('query-sql')!;
const btnExecute       = document.getElementById('btn-execute')!;
const btnDecline       = document.getElementById('btn-decline')!;

const lastQueryEl      = document.getElementById('last-query')!;
const lastQuerySqlEl   = document.getElementById('last-query-sql')!;

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

let completedCount = 0;
const cancelledRuns  = new Set<number>();  // cancelled by researcher
const declinedRuns   = new Set<number>();  // declined by this worker
const confirmedRuns  = new Set<number>();  // confirmed by this worker

// ---------------------------------------------------------------------------
// Parallelism configuration
// Read ?parallel=N from the query string; default to 5.
// ---------------------------------------------------------------------------

const parallelism = Math.max(
  1,
  parseInt(new URLSearchParams(window.location.search).get('parallel') ?? '5', 10) || 5,
);

// ---------------------------------------------------------------------------
// Parallel assignment semaphore
// Allows up to `parallelism` handleAssignment coroutines to run concurrently.
// Each chunk gets a unique DuckDB view name (see engine.ts) so concurrent
// executions cannot clobber each other.
// ---------------------------------------------------------------------------

let activeCount = 0;
const assignmentQueue: ChunkAssignment[] = [];

function dispatchAssignment(db: AsyncDuckDB, assignment: ChunkAssignment, ws: WebSocket, mode: Mode) {
  activeCount++;
  handleAssignment(db, assignment, ws, mode)
    .catch((err) => {
      log(`Unhandled error: ${err}`, true);
    })
    .finally(() => {
      activeCount--;
      const next = assignmentQueue.shift();
      if (next) dispatchAssignment(db, next, ws, mode);
    });
}

// ---------------------------------------------------------------------------
// UI helpers
// ---------------------------------------------------------------------------

function setStatus(state: 'connecting' | 'idle' | 'working' | 'error', msg: string) {
  dot.className = 'dot ' + (state === 'idle' ? 'connected' : state);
  statusText.textContent = msg;
}

function log(msg: string, isError = false) {
  const entry = document.createElement('div');
  entry.className = 'log-entry' + (isError ? ' error' : '');
  entry.textContent = `[${new Date().toLocaleTimeString()}] ${msg}`;
  logEl.prepend(entry);
}

// ---------------------------------------------------------------------------
// Session ID — read from ?session= query parameter
// ---------------------------------------------------------------------------

const sessionID  = new URLSearchParams(window.location.search).get('session') ?? '';
const serverBase = import.meta.env.VITE_API_BASE || `${location.protocol}//${location.host}`;

// ---------------------------------------------------------------------------
// Mode-selection gate
// Returns a promise that resolves with the chosen mode after the user clicks.
// ---------------------------------------------------------------------------

function waitForModeSelection(): Promise<Mode> {
  return new Promise((resolve) => {
    btnAuto.addEventListener('click', () => resolve('auto'),    { once: true });
    btnConfirm.addEventListener('click', () => resolve('confirm'), { once: true });
  });
}

function activateMode(mode: Mode) {
  modeSelectionEl.style.display = 'none';
  workerContentEl.style.display = 'block';

  if (mode === 'auto') {
    modeBadge.textContent = 'Mode: Auto';
    modeBadge.classList.remove('confirm');
  } else {
    modeBadge.textContent = 'Mode: Confirm';
    modeBadge.classList.add('confirm');
  }
}

// ---------------------------------------------------------------------------
// Confirm-mode prompt
// Shows the inline query-review UI and returns a promise that resolves with
// true (execute) or false (decline) once the user clicks a button.
// ---------------------------------------------------------------------------

function promptForRun(runNumber: number, sql: string): Promise<boolean> {
  querySqlEl.textContent = sql;
  queryPromptEl.style.display = 'block';
  setStatus('idle', `Run ${runNumber} — waiting for your decision…`);

  return new Promise((resolve) => {
    function onExecute() {
      cleanup();
      resolve(true);
    }
    function onDecline() {
      cleanup();
      resolve(false);
    }
    function cleanup() {
      btnExecute.removeEventListener('click', onExecute);
      btnDecline.removeEventListener('click', onDecline);
      queryPromptEl.style.display = 'none';
    }

    btnExecute.addEventListener('click', onExecute, { once: true });
    btnDecline.addEventListener('click', onDecline, { once: true });
  });
}

// ---------------------------------------------------------------------------
// Core worker logic
// ---------------------------------------------------------------------------

async function handleAssignment(
  db: AsyncDuckDB,
  assignment: ChunkAssignment,
  ws: WebSocket,
  mode: Mode,
) {
  const { run_number, chunk_id, partition_sql } = assignment;

  // ------------------------------------------------------------------
  // Confirm mode: prompt for the first chunk of each run
  // ------------------------------------------------------------------
  if (mode === 'confirm' && !confirmedRuns.has(run_number) && !declinedRuns.has(run_number)) {
    const approved = await promptForRun(run_number, partition_sql);
    if (approved) {
      confirmedRuns.add(run_number);
      log(`Confirmed — processing run ${run_number}`);
    } else {
      declinedRuns.add(run_number);
      log(`Declined run ${run_number}`);
      return; // drop this chunk; heartbeat timeout will re-queue it
    }
  }

  // ------------------------------------------------------------------
  // Skip declined runs
  // ------------------------------------------------------------------
  if (declinedRuns.has(run_number)) {
    log(`Skipping chunk ${chunk_id.slice(0, 8)} — run ${run_number} was declined`);
    return;
  }

  // ------------------------------------------------------------------
  // Execute the chunk
  // ------------------------------------------------------------------
  currentChunk.textContent = chunk_id.slice(0, 8);
  runNumberDisplay.textContent = String(run_number);
  log(`Run ${run_number} — chunk ${chunk_id.slice(0, 8)} assigned`);
  log(`Partition SQL: ${partition_sql}`);

  const heartbeat = setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify({ type: 'heartbeat', chunk_id }));
    }
  }, 30_000);

  try {
    setStatus('working', 'Fetching and querying chunk data…');
    const resultData = await runPartition(
      db,
      chunk_id,
      assignment.source_url,
      assignment.format,
      assignment.offset,
      assignment.limit,
      partition_sql,
    );

    // Show the last executed query now that runPartition has completed.
    lastQuerySqlEl.textContent = partition_sql;
    lastQueryEl.style.display = 'block';

    if (cancelledRuns.has(run_number)) {
      log(`Skipping upload — run ${run_number} cancelled`);
      return;
    }

    setStatus('working', 'Uploading result…');
    const uploadResp = await fetch(serverBase + assignment.upload_path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/octet-stream' },
      body: resultData,
    });
    if (!uploadResp.ok) throw new Error(`Upload failed: ${uploadResp.status}`);

    completedCount++;
    completedEl.textContent = String(completedCount);
    log(`Run ${run_number} — chunk ${completedCount} complete`);
    setStatus('idle', 'Connected — waiting for next chunk');
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    log(`Error: ${msg}`, true);
    // Don't send a failure signal; heartbeat timeout will re-queue the chunk.
  } finally {
    clearInterval(heartbeat);
    currentChunk.textContent = '—';
    setStatus('idle', 'Connected — waiting for next chunk');
  }
}

// ---------------------------------------------------------------------------
// WebSocket connection with simple exponential backoff reconnect
// ---------------------------------------------------------------------------

async function connect(db: AsyncDuckDB, mode: Mode) {
  if (!sessionID) {
    setStatus('error', 'No session ID — open this page via the researcher-provided URL');
    log('Missing ?session= query parameter', true);
    return;
  }

  const wsUrl = `${serverBase.replace(/^http/, 'ws')}/ws/worker?session=${encodeURIComponent(sessionID)}`;

  setStatus('connecting', 'Connecting to coordinator…');
  log('Connecting…');

  const ws = new WebSocket(wsUrl);

  ws.onopen = () => {
    setStatus('idle', 'Connected — waiting for chunk assignment');
    log('Connected to coordinator');
  };

  ws.onmessage = (event: MessageEvent) => {
    let msg: unknown;
    try {
      msg = JSON.parse(event.data as string);
    } catch {
      log('Received unparseable message', true);
      return;
    }

    const typedMsg = msg as { type: string };
    if (typedMsg.type === 'assign') {
      // Dispatch up to `parallelism` concurrent handleAssignment coroutines.
      // Each chunk uses a unique DuckDB view name so concurrent executions are safe.
      if (activeCount < parallelism) {
        dispatchAssignment(db, msg as ChunkAssignment, ws, mode);
      } else {
        assignmentQueue.push(msg as ChunkAssignment);
      }
    } else if (typedMsg.type === 'run_cancelled') {
      const runNum = (msg as { type: string; run_number: number }).run_number;
      cancelledRuns.add(runNum);
      log(`Run ${runNum} cancelled by researcher`);
    }
  };

  ws.onerror = () => {
    setStatus('error', 'Connection error');
    log('WebSocket error', true);
  };

  ws.onclose = () => {
    setStatus('error', 'Disconnected — reconnecting in 5 s…');
    log('Disconnected');
    setTimeout(() => connect(db, mode), 5_000);
  };
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

(async () => {
  // 1. Wait for the user to pick a mode before doing anything else.
  const mode = await waitForModeSelection();
  activateMode(mode);

  // 2. Show session ID now that the worker UI is visible.
  if (sessionID) {
    sessionIdDisplay.textContent = sessionID;
  } else {
    sessionIdDisplay.textContent = '(none — missing ?session= parameter)';
  }

  // 3. Initialise DuckDB and connect.
  setStatus('connecting', 'Initializing DuckDB WASM…');
  try {
    const db = await initDuckDB();
    log('DuckDB WASM ready');
    await connect(db, mode);
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    setStatus('error', `Failed to initialize: ${msg}`);
    log(`Init error: ${msg}`, true);
  }
})();
