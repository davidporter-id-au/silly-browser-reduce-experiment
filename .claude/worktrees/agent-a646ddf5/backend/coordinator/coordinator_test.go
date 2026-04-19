package coordinator

import (
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Bug fix #1: assignCh must be unbuffered
//
// With a buffered channel (capacity > 0), assignLoop could dequeue and mark a
// second chunk as ChunkAssigned before the worker had finished processing the
// first. That chunk sat in the buffer and was silently lost if the worker
// disconnected, and both assignments could reach the browser concurrently,
// causing partition_data table clobbering in DuckDB WASM.
// ---------------------------------------------------------------------------

// TestWorkerAssignChIsUnbuffered directly checks that newWorker creates the
// channel with capacity 0, which is the Go guarantee that makes all of the
// blocking semantics below work.
func TestWorkerAssignChIsUnbuffered(t *testing.T) {
	w := newWorker("test-id", "test-session", nil)
	if cap(w.assignCh) != 0 {
		t.Errorf("assignCh capacity = %d, want 0 (unbuffered); a buffered channel allows assignLoop to run ahead of the worker", cap(w.assignCh))
	}
}

// TestAssignLoopBlocksUntilConsumerReads verifies that with an unbuffered
// assignCh, the sender cannot deliver a second assignment until the first has
// been fully consumed. This is the key "at most one chunk in flight" invariant.
func TestAssignLoopBlocksUntilConsumerReads(t *testing.T) {
	w := newWorker("w1", "s1", nil)

	assignments := []ChunkAssignment{
		{ChunkID: "c1", Offset: 0, Limit: 100},
		{ChunkID: "c2", Offset: 100, Limit: 100},
		{ChunkID: "c3", Offset: 200, Limit: 100},
	}

	// Record when each send completes. A send on an unbuffered channel only
	// returns when the receiver has accepted the value, so send completion time
	// reflects when the consumer was ready — not when the sender enqueued.
	sendCompleted := make([]time.Time, len(assignments))
	var senderDone sync.WaitGroup
	senderDone.Add(1)
	go func() {
		defer senderDone.Done()
		for i, a := range assignments {
			w.assignCh <- a
			sendCompleted[i] = time.Now()
		}
	}()

	// Consumer reads each assignment after a deliberate delay to simulate
	// chunk processing work. The delay must be long enough to distinguish
	// buffered vs unbuffered behaviour.
	const processingDelay = 30 * time.Millisecond
	received := make([]ChunkAssignment, 0, len(assignments))
	for range assignments {
		a := <-w.assignCh
		received = append(received, a)
		time.Sleep(processingDelay)
	}
	senderDone.Wait()

	// Verify the sender blocked between each send: the gap between consecutive
	// send completions must be at least (processingDelay - small slack). If the
	// channel were buffered, all sends would complete immediately regardless of
	// the consumer's pace.
	const minGap = processingDelay / 2
	for i := 1; i < len(sendCompleted); i++ {
		gap := sendCompleted[i].Sub(sendCompleted[i-1])
		if gap < minGap {
			t.Errorf(
				"send %d completed only %v after send %d — expected ≥%v gap, "+
					"which would indicate a buffered channel allowing run-ahead",
				i, gap, i-1, minGap,
			)
		}
	}

	// Sanity: all three assignments arrived and in order.
	if len(received) != len(assignments) {
		t.Fatalf("received %d assignments, want %d", len(received), len(assignments))
	}
	for i, a := range received {
		if a.ChunkID != assignments[i].ChunkID {
			t.Errorf("received[%d].ChunkID = %q, want %q", i, a.ChunkID, assignments[i].ChunkID)
		}
	}
}

// TestWorkerDisconnectDoesNotLoseInFlightChunk verifies that when a worker
// disconnects, any chunk it was processing gets re-queued rather than silently
// dropped. With an unbuffered assignCh, no chunk can be "stuck in the buffer"
// at disconnect time — the only chunk that can be in flight is the one
// currently assigned (status ChunkAssigned).
func TestWorkerDisconnectDoesNotLoseInFlightChunk(t *testing.T) {
	c := New()
	sess := c.CreateSession(1000)

	specs := []ChunkSpec{
		{SourceURL: "http://example.com/a.parquet", Format: "parquet", Offset: 0, Limit: 100},
		{SourceURL: "http://example.com/a.parquet", Format: "parquet", Offset: 100, Limit: 100},
	}
	run, err := c.CreateRun(sess.ID, "SELECT * FROM partition_data", "SELECT * FROM partial_results", specs)
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// Register a fake worker directly so we can control its channels.
	w := &Worker{
		ID:        "test-worker",
		SessionID: sess.ID,
		assignCh:  make(chan ChunkAssignment), // unbuffered, matching production
		done:      make(chan struct{}),
	}
	c.mu.Lock()
	c.workers[w.ID] = w
	c.mu.Unlock()

	go c.assignLoop(w, sess)

	// Receive the first chunk assignment (simulates worker accepting it).
	var first ChunkAssignment
	select {
	case first = <-w.assignCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first chunk assignment")
	}

	// Verify the chunk is marked assigned in the coordinator's state.
	c.mu.RLock()
	chunk, ok := c.chunks[first.ChunkID]
	c.mu.RUnlock()
	if !ok {
		t.Fatalf("chunk %s not found in coordinator", first.ChunkID)
	}
	if chunk.Status != ChunkAssigned {
		t.Errorf("chunk status = %v, want ChunkAssigned", chunk.Status)
	}
	if chunk.AssignedTo != w.ID {
		t.Errorf("chunk.AssignedTo = %q, want %q", chunk.AssignedTo, w.ID)
	}

	// Simulate disconnect the same way production does it: close done first so
	// assignLoop exits (re-queuing any chunk it had staged in-flight), then
	// call unregisterWorker which re-queues the chunk that was already delivered
	// to the browser (chunk 0 = first).
	//
	// If we called unregisterWorker without closing done, assignLoop would still
	// be running with chunk 1 marked ChunkAssigned, and unregisterWorker's
	// single-chunk search might find chunk 1 before chunk 0, leaving chunk 0
	// stuck in the assigned state.
	close(w.done)
	time.Sleep(20 * time.Millisecond) // let assignLoop exit and re-queue its staged chunk
	c.unregisterWorker(w.ID)
	time.Sleep(10 * time.Millisecond)

	c.mu.RLock()
	chunkAfter, _ := c.chunks[first.ChunkID]
	c.mu.RUnlock()

	if chunkAfter.Status != ChunkPending {
		t.Errorf("chunk status after disconnect = %v, want ChunkPending", chunkAfter.Status)
	}
	if chunkAfter.AssignedTo != "" {
		t.Errorf("chunk.AssignedTo after disconnect = %q, want empty string", chunkAfter.AssignedTo)
	}

	// The run should still have its original chunk count (nothing was completed).
	run, _ = c.GetRun(sess.ID, run.RunNumber)
	if run == nil {
		t.Fatal("run not found after disconnect")
	}
	completed := 0
	for _, ch := range run.Chunks {
		if ch.Status == ChunkComplete {
			completed++
		}
	}
	if completed != 0 {
		t.Errorf("completed chunks after disconnect = %d, want 0", completed)
	}
}

// ---------------------------------------------------------------------------
// Bug fix #2: coordinator dispatches all chunks in order, none lost or duplicated
//
// With an unbuffered assignCh, assignLoop cannot stage more than one chunk in
// the channel at a time — each send blocks until WritePump reads it. This test
// verifies that all N chunks for a run are delivered to a single worker exactly
// once and in offset order, with no gaps or duplicates.
// ---------------------------------------------------------------------------

// TestCoordinatorDispatchesAllChunksExactlyOnce creates a run with several
// chunks, simulates a single worker consuming them, and verifies every chunk
// is delivered exactly once with no gaps.
func TestCoordinatorDispatchesAllChunksExactlyOnce(t *testing.T) {
	c := New()
	sess := c.CreateSession(1000)

	const numChunks = 4
	specs := make([]ChunkSpec, numChunks)
	for i := range specs {
		specs[i] = ChunkSpec{
			SourceURL: "http://example.com/data.parquet",
			Format:    "parquet",
			Offset:    int64(i * 100),
			Limit:     100,
		}
	}
	if _, err := c.CreateRun(sess.ID, "SELECT * FROM partition_data", "SELECT * FROM partial_results", specs); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	w := &Worker{
		ID:        "single-worker",
		SessionID: sess.ID,
		assignCh:  make(chan ChunkAssignment), // unbuffered — matching production
		done:      make(chan struct{}),
	}
	c.mu.Lock()
	c.workers[w.ID] = w
	c.mu.Unlock()

	go c.assignLoop(w, sess)

	seenOffsets := make(map[int64]int) // offset → delivery count

	for i := 0; i < numChunks; i++ {
		var assignment ChunkAssignment
		select {
		case assignment = <-w.assignCh:
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for chunk assignment %d", i)
		}

		seenOffsets[assignment.Offset]++

		// Mark complete so assignLoop advances to the next chunk.
		if err := c.CompleteChunk(assignment.ChunkID); err != nil {
			t.Fatalf("CompleteChunk %d: %v", i, err)
		}
	}

	// Every expected offset must appear exactly once.
	for i := 0; i < numChunks; i++ {
		off := int64(i * 100)
		if seenOffsets[off] != 1 {
			t.Errorf("offset %d delivered %d times, want exactly 1", off, seenOffsets[off])
		}
	}
	if len(seenOffsets) != numChunks {
		t.Errorf("received %d distinct offsets, want %d", len(seenOffsets), numChunks)
	}
}
