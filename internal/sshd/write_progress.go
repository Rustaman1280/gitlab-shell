// Package sshd provides write-progress timeout tracking for SSH session channels.
package sshd

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

const (
	// writeStallOutcome is the structured log outcome emitted when a session is
	// terminated because writes to its SSH channel stopped making progress.
	writeStallOutcome = "write_stall"

	// maxWriteChunkSize bounds each underlying Write call to the standard 32 KiB
	// SSH channel packet payload size so a single large Write that is steadily
	// draining resets the progress timer as each chunk completes.
	maxWriteChunkSize = 32 * 1024
)

// errWriteStall indicates that a session was terminated because writing to the
// SSH channel made no progress within write_progress_timeout.
var errWriteStall = errors.New("ssh channel write stalled")

// writeProgressMonitor watches in-flight writes across a session's output
// streams (stdout and stderr) and invokes onStall at most once if a write
// stays blocked without any write progress for at least timeout.
type writeProgressMonitor struct {
	timeout time.Duration
	onStall func()

	mu           sync.Mutex
	active       int
	stallStart   time.Time
	timer        *time.Timer
	timerRunning bool
	closed       bool
	stalledFlag  bool
	fireDone     chan struct{}
}

func newWriteProgressMonitor(timeout time.Duration, onStall func()) *writeProgressMonitor {
	return &writeProgressMonitor{
		timeout: timeout,
		onStall: onStall,
	}
}

func (m *writeProgressMonitor) wrap(w io.Writer) io.Writer {
	if w == nil || m.timeout <= 0 {
		return w
	}

	return &writeProgressWriter{
		w:       w,
		monitor: m,
	}
}

func (m *writeProgressMonitor) stalled() bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.stalledFlag
}

func (m *writeProgressMonitor) close() {
	m.mu.Lock()
	m.closed = true
	if m.timer != nil {
		m.timer.Stop()
	}
	m.timerRunning = false
	fireDone := m.fireDone
	m.mu.Unlock()

	if fireDone != nil {
		<-fireDone
	}
}

func (m *writeProgressMonitor) beginWrite() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.stalledFlag {
		return errWriteStall
	}
	if m.closed || m.timeout <= 0 {
		return nil
	}

	now := time.Now()
	m.active++
	if m.active == 1 {
		m.stallStart = now
	}

	if !m.timerRunning {
		if m.timer == nil {
			m.timer = time.AfterFunc(m.timeout, m.onTimeout)
		} else {
			m.timer.Reset(m.timeout)
		}
		m.timerRunning = true
	}

	return nil
}

func (m *writeProgressMonitor) endWrite(madeProgress bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.active > 0 {
		m.active--
	}

	if m.closed || m.stalledFlag {
		return
	}

	if m.active == 0 {
		m.stallStart = time.Time{}
		return
	}

	if madeProgress {
		m.stallStart = time.Now()
	}
}

func (m *writeProgressMonitor) onTimeout() {
	m.mu.Lock()
	if m.closed || m.stalledFlag || m.active == 0 {
		m.timerRunning = false
		m.mu.Unlock()
		return
	}

	remaining := m.timeout - time.Since(m.stallStart)
	if remaining > 0 {
		m.timer.Reset(remaining)
		m.mu.Unlock()
		return
	}

	m.stalledFlag = true
	m.timerRunning = false
	fireDone := make(chan struct{})
	m.fireDone = fireDone
	m.mu.Unlock()

	defer close(fireDone)
	if m.onStall != nil {
		m.onStall()
	}
}

type writeProgressWriter struct {
	w       io.Writer
	monitor *writeProgressMonitor
}

func (w *writeProgressWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		if w.monitor.stalled() {
			return 0, errWriteStall
		}
		return w.w.Write(p)
	}

	var total int
	for len(p) > 0 {
		chunk := p
		if len(chunk) > maxWriteChunkSize {
			chunk = chunk[:maxWriteChunkSize]
		}

		if err := w.monitor.beginWrite(); err != nil {
			return total, err
		}

		n, err := w.w.Write(chunk)
		w.monitor.endWrite(n > 0)
		total += n

		if err != nil {
			if w.monitor.stalled() {
				return total, fmt.Errorf("%w: %w", errWriteStall, err)
			}
			return total, err
		}

		if n == 0 {
			return total, io.ErrShortWrite
		}

		p = p[n:]
	}

	return total, nil
}
