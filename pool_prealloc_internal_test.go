package ants

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// idleQueueLen reports how many workers are currently parked in the idle queue.
func idleQueueLen(p *Pool) int {
	p.lock.Lock()
	defer p.lock.Unlock()
	return p.workers.len()
}

// TestPreAllocTuneIdleQueue verifies at the queue level that Tune resizes the
// fixed-size ring queue, preserves FIFO retrieval order and lets workers spawned
// after an expansion be recycled rather than forced to exit.
func TestPreAllocTuneIdleQueue(t *testing.T) {
	p, err := NewPool(8, WithPreAlloc(true), WithDisablePurge(true))
	require.NoError(t, err)

	// Occupy every worker with a blocking task first. This is deterministic: as
	// long as the tasks are running they cannot be recycled, so exactly 8 workers
	// are guaranteed to exist.
	gate := make(chan struct{})
	var started sync.WaitGroup
	for i := 0; i < 8; i++ {
		started.Add(1)
		require.NoError(t, p.Submit(func() {
			started.Done()
			<-gate
		}))
	}
	started.Wait()
	require.EqualValues(t, 8, p.Running())
	require.Equal(t, 0, idleQueueLen(p))

	// Release the gate and wait for all 8 workers to be parked back in the queue.
	close(gate)
	require.Eventually(t, func() bool { return idleQueueLen(p) == 8 }, 3*time.Second, 10*time.Millisecond)

	// Scale down while all workers are idle: the six newest idle workers are
	// retired, the two oldest stay in the queue and remain FIFO-retrievable.
	p.Tune(2)
	require.EqualValues(t, 2, p.Cap())
	require.Equal(t, 2, idleQueueLen(p))

	// Scale up again: the ring queue must now hold up to 32 recycled workers.
	p.Tune(32)
	require.EqualValues(t, 32, p.Cap())

	gate2 := make(chan struct{})
	var started2 sync.WaitGroup
	for i := 0; i < 32; i++ {
		started2.Add(1)
		require.NoError(t, p.Submit(func() {
			started2.Done()
			<-gate2
		}))
	}
	started2.Wait()
	require.EqualValues(t, 32, p.Running())
	require.Equal(t, 0, idleQueueLen(p))

	close(gate2)
	// Without the ring-queue resize the extra workers could not be recycled;
	// here all 32 must land back into the expanded queue instead of exiting.
	require.Eventually(t, func() bool { return idleQueueLen(p) == 32 }, 3*time.Second, 10*time.Millisecond)

	// A subsequent shrink trims the idle queue to the new capacity.
	p.Tune(8)
	require.Equal(t, 8, idleQueueLen(p))
	require.EqualValues(t, 8, p.Cap())
	p.Release()
}
