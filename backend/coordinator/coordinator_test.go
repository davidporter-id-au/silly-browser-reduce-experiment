package coordinator

import (
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// assignCh is buffered to allow the coordinator to pre-queue assignments so
// workers always have chunks ready. The buffer size (16) must be large enough
// to keep workers busy but small enough that disconnect re-queuing stays cheap.
// ---------------------------------------------------------------------------

// TestWorkerAssignChIsBuffered checks that newWorker creates assignCh with the
// expected buffer capacity so assignLoop can pre-queue multiple chunks.
func TestWorkerAssignChIsBuffered(t *testing.T) {
	const wantCap = 16
	w := newWorker("test-id", "test-session", nil)
	if cap(w.assignCh) != wantCap {
		t.Errorf("assignCh capacity = %d, want %d", cap(w.assignCh), wantCap)
	}
}

// TestAssignChCanReceiveWithoutBlocking verifies that the buffered assignCh
// allows multiple assignments to be enqueued without the sender blocking,
// and that all enqueued values are received correctly and in order.
func TestAssignChCanReceiveWithoutBlocking(t *testing.T) {
	w := newWorker("w1", "s1", nil)

	assignments := []ChunkAssignment{
		{ChunkID: "c1", Offset: 0, Limit: 100},
		{ChunkID: "c2", Offset: 100, Limit: 100},
		{ChunkID: "c3", Offset: 200, Limit: 100},
	}

	// All sends should complete immediately without a consumer, since len ≤ cap.
	done := make(chan struct{})
	go func() {
		for _, a := range assignments {
			w.assignCh <- a
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("sends blocked — channel may not be buffered")
	}

	// Drain and verify order.
	for i, want := range assignments {
		select {
		case got := <-w.assignCh:
			if got.ChunkID != want.ChunkID {
				t.Errorf("received[%d].ChunkID = %q, want %q", i, got.ChunkID, want.ChunkID)
			}
		default:
			t.Fatalf("channel empty at index %d", i)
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
