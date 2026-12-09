package githttp

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"gitlab.com/gitlab-org/labkit/v2/log"

	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command/readwriter"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/gitlabnet/git"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/pktline"
)

const (
	idleSplitV1   = "v1"
	gitProtocolV2 = "version=2"

	// The Cloudflare Workers runtime cancels the forwarding of a request body
	// 30 seconds after the Worker returned the response, which Workhorse sends
	// before it reads the body. Both values stay well below that.
	defaultIdleSplitAfter = 5 * time.Second
	defaultMaxRequestAge  = 20 * time.Second

	// Matches Gitaly's default upload-pack negotiation timeout, which bounds the
	// same silent client on the direct path.
	defaultIdleSessionTimeout = 10 * time.Minute
)

// pullSession forwards a Cells SSH-over-HTTP fetch as one or more
// ssh-upload-pack requests. It ends the current request when the client goes
// quiet at a point where upload-pack keeps no state, and opens a new request
// when the client sends again, so no request body stays open long enough for
// the edge to cut it.
type pullSession struct {
	gitClient  *cellsGitClient
	uploadPack func(context.Context, io.Reader) (*http.Response, error)
	in         io.Reader
	out        *activityWriter
	v2         bool
	packets    <-chan []byte // closed when stdin ends

	idleSplitAfter     time.Duration
	maxRequestAge      time.Duration
	idleSessionTimeout time.Duration

	logger   *slog.Logger
	requests int
}

func newPullSession(rw *readwriter.ReadWriter, gitClient *cellsGitClient, gitProtocolVersion string) *pullSession {
	return &pullSession{
		gitClient:          gitClient,
		uploadPack:         gitClient.SSHUploadPack,
		in:                 rw.In,
		out:                &activityWriter{w: rw.Out},
		v2:                 gitProtocolVersion == gitProtocolV2,
		idleSplitAfter:     defaultIdleSplitAfter,
		maxRequestAge:      defaultMaxRequestAge,
		idleSessionTimeout: defaultIdleSessionTimeout,
	}
}

func (s *pullSession) run(ctx context.Context) error {
	s.logger = log.FromContext(ctx)
	done := make(chan struct{})
	defer close(done)
	s.packets = readPackets(s.in, done)
	defer func() {
		s.logger.InfoContext(ctx, "Cells: SSH-over-HTTP upload-pack session ended", slog.Int("requests", s.requests))
	}()

	var first []byte
	for {
		split, err := s.request(ctx, first)
		if err != nil || !split {
			return err
		}

		select {
		case first = <-s.packets:
			// Stdin ended, or the client's end flush: nothing is left to fetch.
			if first == nil || pktline.IsFlush(first) {
				return nil
			}
		case <-time.After(s.idleSessionTimeout):
			s.logger.InfoContext(ctx, "Cells: SSH client sent nothing after an upload-pack request split",
				slog.Float64("timeout_s", s.idleSessionTimeout.Seconds()))
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// request runs one ssh-upload-pack request, starting with the client packet
// first if it is a reopened one. It returns once the response has ended, and
// reports split when it ended the body at a safe point so the client may go on
// with a new request.
func (s *pullSession) request(ctx context.Context, first []byte) (bool, error) {
	s.requests++
	body := git.NewReplayBody(git.DefaultReplayLimit)
	reader := body.Reader()
	r := &pullRequest{s: s, w: s.gitClient.framing.writer(body), packets: s.packets, started: time.Now()}
	defer r.w.Close() //nolint:errcheck // stops the keepalive timer

	opened := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		// Only Abort releases a Write blocked on the replay window.
		defer body.Abort()
		result <- s.relay(ctx, reader, first != nil, opened)
	}()

	if first != nil {
		r.forward(first)
	}

	for {
		select {
		case packet, ok := <-r.packets:
			if !ok {
				r.closeBody()
				continue
			}
			r.forward(packet)
		case <-opened:
			r.openedAt = time.Now()
			opened = nil
		case <-r.splitTimer():
			r.splitIfDue(ctx)
		case err := <-result:
			return r.split && err == nil, err
		case <-ctx.Done():
			body.Abort()
			<-result //nolint:errcheck // nothing may write to the client after the session returns
			return false, ctx.Err()
		}
	}
}

// pullRequest is the client side of one request. packets is nil once the body
// is closed, so the next client packet waits for the next request.
type pullRequest struct {
	s       *pullSession
	w       bodyWriter
	packets <-chan []byte

	started, openedAt, lastClient time.Time
	inCommand, forwarded, split   bool
}

// atSafePoint: protocol v2 between commands, v0/v1 before the first packet.
func (r *pullRequest) atSafePoint() bool {
	return !r.inCommand && (r.s.v2 || !r.forwarded)
}

func (r *pullRequest) closeBody() {
	_ = r.w.Close()
	r.packets = nil
}

func (r *pullRequest) forward(packet []byte) {
	atSafePoint := r.atSafePoint()
	if _, err := r.w.Write(packet); err != nil {
		// The response has ended; its result decides.
		r.packets = nil
		return
	}
	r.lastClient = time.Now()

	switch {
	case pktline.IsDone(packet):
		_, _ = r.w.Write(pktline.PktFlush())
		r.closeBody()
	case pktline.IsFlush(packet) && atSafePoint:
		r.closeBody() // the client's end flush
	case r.s.v2:
		r.inCommand = !pktline.IsFlush(packet)
	default:
		r.forwarded = true
	}
}

// splitTimer runs only while the body is open at a safe point, and only after
// the opening message has reached the client, which cannot send before that.
func (r *pullRequest) splitTimer() <-chan time.Time {
	if r.packets == nil || r.openedAt.IsZero() || !r.atSafePoint() {
		return nil
	}
	return time.After(time.Until(r.splitDeadline()))
}

// splitDeadline is idleSplitAfter with no traffic either way, or for v2
// maxRequestAge, whichever comes first.
func (r *pullRequest) splitDeadline() time.Time {
	last := r.openedAt
	for _, t := range []time.Time{r.lastClient, r.s.out.lastActive()} {
		if t.After(last) {
			last = t
		}
	}
	deadline := last.Add(r.s.idleSplitAfter)
	if age := r.started.Add(r.s.maxRequestAge); r.s.v2 && age.Before(deadline) {
		return age
	}
	return deadline
}

func (r *pullRequest) splitIfDue(ctx context.Context) {
	if time.Now().Before(r.splitDeadline()) {
		return // the response wrote to the client meanwhile
	}

	// The flush keeps v0/v1 upload-pack from failing on a bare end of input.
	_, _ = r.w.Write(pktline.PktFlush())
	r.closeBody()
	r.split = true

	age := time.Since(r.started)
	reason := "idle"
	if r.s.v2 && age >= r.s.maxRequestAge {
		reason = "age"
	}
	r.s.logger.InfoContext(ctx, "Cells: ending upload-pack request while the client is idle",
		slog.String("split_reason", reason), slog.Float64("request_age_s", age.Seconds()))
}

// relay copies the response to the client and closes opened once the opening
// message, through its first flush, has reached it. A reopened request starts
// with the opening message the client already has, so it is discarded. The
// first response reaches the client unchanged, even when it is not an opening
// message, such as an ERR packet, as on the single-request path.
func (s *pullSession) relay(ctx context.Context, body io.Reader, reopened bool, opened chan<- struct{}) error {
	response, err := s.uploadPack(ctx, body)
	if err != nil {
		return err
	}
	defer response.Body.Close() //nolint:errcheck

	// The buffer keeps the opening message in large writes rather than one
	// write per pkt-line read.
	var src io.Reader = response.Body
	var buf *bufio.Writer
	if !reopened {
		buf = bufio.NewWriterSize(s.out, 32*1024)
		src = io.TeeReader(response.Body, buf)
	}
	openingErr := copyAdvertisement(io.Discard, src)
	if buf != nil {
		if err = buf.Flush(); err != nil {
			return err
		}
	}
	if openingErr == nil {
		close(opened)
	} else if reopened {
		return openingErr
	}

	_, err = io.Copy(s.out, response.Body)
	return err
}

// readPackets owns stdin for the whole session: a second scanner would lose
// bytes the first one read ahead. A scan error ends input like EOF, as on the
// single-request path.
func readPackets(in io.Reader, done <-chan struct{}) <-chan []byte {
	packets := make(chan []byte)
	go func() {
		defer close(packets)
		scanner := pktline.NewScanner(in)
		for scanner.Scan() {
			select {
			case packets <- bytes.Clone(scanner.Bytes()):
			case <-done:
				return
			}
		}
	}()
	return packets
}

// activityWriter records when response bytes last reached the client. A write
// still in progress counts as activity, so a slow SSH reader is not mistaken
// for an idle client. Writes never overlap: requests run one after another.
type activityWriter struct {
	w       io.Writer
	last    atomic.Int64
	writing atomic.Bool
}

func (a *activityWriter) Write(p []byte) (int, error) {
	a.writing.Store(true)
	defer func() {
		a.last.Store(time.Now().UnixNano())
		a.writing.Store(false)
	}()
	return a.w.Write(p)
}

func (a *activityWriter) lastActive() time.Time {
	if a.writing.Load() {
		return time.Now()
	}
	return time.Unix(0, a.last.Load())
}
