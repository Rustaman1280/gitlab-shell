package sshd

import (
	"bytes"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type blockingWriter struct {
	unblock    chan struct{}
	closeOnce  sync.Once
	writeCount atomic.Int32
	started    chan struct{}
	startOnce  sync.Once
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{
		unblock: make(chan struct{}),
		started: make(chan struct{}),
	}
}

func (b *blockingWriter) Write(_ []byte) (int, error) {
	b.writeCount.Add(1)
	b.startOnce.Do(func() { close(b.started) })
	<-b.unblock
	return 0, io.EOF
}

func (b *blockingWriter) close() {
	b.closeOnce.Do(func() { close(b.unblock) })
}

type pacedWriter struct {
	delay time.Duration
	mu    sync.Mutex
	buf   bytes.Buffer
	calls int
}

func (p *pacedWriter) Write(data []byte) (int, error) {
	time.Sleep(p.delay)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	return p.buf.Write(data)
}

func TestWriteProgressMonitorBlockedWriteTriggersStallOnce(t *testing.T) {
	bw := newBlockingWriter()
	var stallCount atomic.Int32

	monitor := newWriteProgressMonitor(30*time.Millisecond, func() {
		stallCount.Add(1)
		bw.close()
	})
	defer monitor.close()

	w := monitor.wrap(bw)

	n, err := w.Write([]byte("payload"))
	require.Zero(t, n)
	require.ErrorIs(t, err, errWriteStall)
	require.ErrorIs(t, err, io.EOF)
	require.True(t, monitor.stalled())
	require.Equal(t, int32(1), stallCount.Load())

	// Subsequent writes fail immediately without invoking the underlying writer again.
	callsBefore := bw.writeCount.Load()
	n, err = w.Write([]byte("more"))
	require.Zero(t, n)
	require.ErrorIs(t, err, errWriteStall)
	require.Equal(t, callsBefore, bw.writeCount.Load())
	require.Equal(t, int32(1), stallCount.Load())

	// Zero-length write after stall also returns errWriteStall.
	n, err = w.Write(nil)
	require.Zero(t, n)
	require.ErrorIs(t, err, errWriteStall)
}

func TestWriteProgressMonitorConcurrentStdoutStderrStallCountsOnce(t *testing.T) {
	outBW := newBlockingWriter()
	errBW := newBlockingWriter()
	var stallCount atomic.Int32

	monitor := newWriteProgressMonitor(30*time.Millisecond, func() {
		stallCount.Add(1)
		outBW.close()
		errBW.close()
	})
	defer monitor.close()

	outW := monitor.wrap(outBW)
	errW := monitor.wrap(errBW)

	var wg sync.WaitGroup
	errs := make([]error, 2)

	wg.Go(func() {
		_, errs[0] = outW.Write([]byte("stdout"))
	})
	wg.Go(func() {
		_, errs[1] = errW.Write([]byte("stderr"))
	})

	wg.Wait()

	require.ErrorIs(t, errs[0], errWriteStall)
	require.ErrorIs(t, errs[1], errWriteStall)
	require.True(t, monitor.stalled())
	require.Equal(t, int32(1), stallCount.Load())
}

func TestWriteProgressMonitorActiveStreamingExceedingAggregateTimeout(t *testing.T) {
	pw := &pacedWriter{delay: 10 * time.Millisecond}
	var stallCount atomic.Int32

	monitor := newWriteProgressMonitor(300*time.Millisecond, func() {
		stallCount.Add(1)
	})
	defer monitor.close()

	w := monitor.wrap(pw)

	// 40 writes * 10ms = ~400ms total (> 300ms timeout), with a 30x margin per write.
	const writes = 40
	chunk := []byte("0123456789")
	for range writes {
		n, err := w.Write(chunk)
		require.NoError(t, err)
		require.Equal(t, len(chunk), n)
	}

	require.False(t, monitor.stalled())
	require.Zero(t, stallCount.Load())
	require.Len(t, pw.buf.Bytes(), writes*len(chunk))
}

func TestWriteProgressMonitorLargeSingleWriteResetsProgressPerChunk(t *testing.T) {
	pw := &pacedWriter{delay: 10 * time.Millisecond}
	var stallCount atomic.Int32

	monitor := newWriteProgressMonitor(300*time.Millisecond, func() {
		stallCount.Add(1)
	})
	defer monitor.close()

	w := monitor.wrap(pw)

	// 40 chunks * 10ms = ~400ms total (> 300ms timeout), each 32 KiB chunk completes in ~10ms.
	const chunks = 40
	payload := bytes.Repeat([]byte("a"), chunks*maxWriteChunkSize)
	n, err := w.Write(payload)
	require.NoError(t, err)
	require.Equal(t, len(payload), n)
	require.False(t, monitor.stalled())
	require.Zero(t, stallCount.Load())
	require.Equal(t, chunks, pw.calls)
}

func TestWriteProgressMonitorProgressOnOneStreamPreventsStallWhileOtherBlocks(t *testing.T) {
	outPW := &pacedWriter{delay: 10 * time.Millisecond}
	errBW := newBlockingWriter()
	var stallCount atomic.Int32

	monitor := newWriteProgressMonitor(250*time.Millisecond, func() {
		stallCount.Add(1)
		errBW.close()
	})
	defer monitor.close()

	outW := monitor.wrap(outPW)
	errW := monitor.wrap(errBW)

	errDone := make(chan error, 1)
	go func() {
		_, err := errW.Write([]byte("blocked-stderr"))
		errDone <- err
	}()
	<-errBW.started

	// Keep stdout completing writes past the 250ms timeout (35 * 10ms = ~350ms)
	// while stderr stays blocked, exercising endWrite's madeProgress branch.
	const writes = 35
	for range writes {
		n, err := outW.Write([]byte("stdout-chunk"))
		require.NoError(t, err)
		require.Equal(t, len("stdout-chunk"), n)
	}

	require.False(t, monitor.stalled())
	require.Zero(t, stallCount.Load())

	// Once stdout stops writing, the still-blocked stderr write trips the stall timeout.
	require.ErrorIs(t, <-errDone, errWriteStall)
	require.True(t, monitor.stalled())
	require.Equal(t, int32(1), stallCount.Load())
}

func TestWriteProgressMonitorIdleGapBetweenWritesThenStall(t *testing.T) {
	var buf bytes.Buffer
	bw := newBlockingWriter()
	var stallCount atomic.Int32

	monitor := newWriteProgressMonitor(25*time.Millisecond, func() {
		stallCount.Add(1)
		bw.close()
	})
	defer monitor.close()

	fastW := monitor.wrap(&buf)
	slowW := monitor.wrap(bw)

	// First write completes quickly; wait for the timer to actually fire and
	// disarm during the idle gap rather than assuming a fixed sleep was enough.
	n, err := fastW.Write([]byte("hello"))
	require.NoError(t, err)
	require.Equal(t, 5, n)

	require.Eventually(t, func() bool {
		monitor.mu.Lock()
		defer monitor.mu.Unlock()
		return monitor.timer != nil && !monitor.timerRunning
	}, time.Second, 5*time.Millisecond)
	require.False(t, monitor.stalled())
	require.Zero(t, stallCount.Load())

	// Subsequent fast write rearms the timer and still succeeds after the idle gap.
	n, err = fastW.Write([]byte(" world"))
	require.NoError(t, err)
	require.Equal(t, 6, n)
	require.False(t, monitor.stalled())

	// Wait for the rearmed timer to disarm again, then verify a blocked write
	// rearms it and trips on stall.
	require.Eventually(t, func() bool {
		monitor.mu.Lock()
		defer monitor.mu.Unlock()
		return !monitor.timerRunning
	}, time.Second, 5*time.Millisecond)

	n, err = slowW.Write([]byte("blocked"))
	require.Zero(t, n)
	require.ErrorIs(t, err, errWriteStall)
	require.True(t, monitor.stalled())
	require.Equal(t, int32(1), stallCount.Load())
}

func TestWriteProgressMonitorExternalDisconnectDoesNotStall(t *testing.T) {
	bw := newBlockingWriter()
	var stallCount atomic.Int32

	monitor := newWriteProgressMonitor(time.Second, func() {
		stallCount.Add(1)
	})
	defer monitor.close()

	w := monitor.wrap(bw)

	go func() {
		<-bw.started
		time.Sleep(10 * time.Millisecond)
		bw.close()
	}()

	n, err := w.Write([]byte("data"))
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
	require.NotErrorIs(t, err, errWriteStall)
	require.False(t, monitor.stalled())
	require.Zero(t, stallCount.Load())
}

func TestWriteProgressMonitorCloseWaitsForInFlightOnStall(t *testing.T) {
	bw := newBlockingWriter()
	entered := make(chan struct{})
	var finished atomic.Bool

	monitor := newWriteProgressMonitor(20*time.Millisecond, func() {
		close(entered)
		bw.close()
		time.Sleep(30 * time.Millisecond)
		finished.Store(true)
	})

	w := monitor.wrap(bw)

	done := make(chan error, 1)
	go func() {
		_, err := w.Write([]byte("stall"))
		done <- err
	}()

	<-entered
	// Even if Write already unblocked, close() must wait for onStall to finish.
	monitor.close()
	require.True(t, finished.Load())
	require.ErrorIs(t, <-done, errWriteStall)
}

func TestWriteProgressMonitorWrapNilAndDisabled(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Second} {
		t.Run(timeout.String(), func(t *testing.T) {
			monitor := newWriteProgressMonitor(timeout, func() {
				t.Fatal("onStall must not be called when timeout is disabled")
			})
			defer monitor.close()

			require.Nil(t, monitor.wrap(nil))

			var buf bytes.Buffer
			wrapped := monitor.wrap(&buf)
			require.Same(t, &buf, wrapped)

			require.NoError(t, monitor.beginWrite())
			monitor.endWrite(true)
			require.False(t, monitor.stalled())
			require.Nil(t, monitor.timer)
		})
	}
}

// TestWriteProgressMonitorBoundaryCompletionRace verifies that concurrent write
// completion and timer expiry produce no duplicate stalls and no data races.
func TestWriteProgressMonitorBoundaryCompletionRace(t *testing.T) {
	for range 20 {
		bw := newBlockingWriter()
		var stallCount atomic.Int32

		monitor := newWriteProgressMonitor(5*time.Millisecond, func() {
			stallCount.Add(1)
			bw.close()
		})
		w := monitor.wrap(bw)

		var wg sync.WaitGroup
		wg.Go(func() {
			_, _ = w.Write([]byte("race"))
		})
		wg.Go(func() {
			time.Sleep(5 * time.Millisecond)
			bw.close()
		})

		wg.Wait()
		monitor.close()
		require.LessOrEqual(t, stallCount.Load(), int32(1))
	}
}

func TestWriteProgressMonitorWaitForDrain(t *testing.T) {
	t.Run("returns true when write unblocks within grace", func(t *testing.T) {
		bw := newBlockingWriter()
		var drained atomic.Bool

		var monitor *writeProgressMonitor
		monitor = newWriteProgressMonitor(20*time.Millisecond, func() {
			bw.close()
			drained.Store(monitor.waitForDrain(time.Second))
		})
		defer monitor.close()

		_, err := monitor.wrap(bw).Write([]byte("unblocks"))
		require.ErrorIs(t, err, errWriteStall)
		monitor.close()
		require.True(t, drained.Load())
	})

	t.Run("returns false when write stays blocked past grace", func(t *testing.T) {
		bw := newBlockingWriter()
		var drained atomic.Bool
		drained.Store(true)

		var monitor *writeProgressMonitor
		monitor = newWriteProgressMonitor(20*time.Millisecond, func() {
			drained.Store(monitor.waitForDrain(20 * time.Millisecond))
			bw.close()
		})
		defer monitor.close()

		_, err := monitor.wrap(bw).Write([]byte("stays-blocked"))
		require.ErrorIs(t, err, errWriteStall)
		monitor.close()
		require.False(t, drained.Load())
	})
}
