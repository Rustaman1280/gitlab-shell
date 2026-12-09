package githttp

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/gitlab-org/labkit/v2/log"

	clientpkg "gitlab.com/gitlab-org/gitlab-shell/v14/client"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command/commandargs"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command/readwriter"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/pktline"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/sshenv"
)

const (
	testProtocolV0 = ""

	sessionDeadline = 10 * time.Second

	splitLogMessage   = "Cells: ending upload-pack request while the client is idle"
	sessionEndMessage = "Cells: SSH-over-HTTP upload-pack session ended"
	forbiddenMessage  = "You are not allowed to download code from this project."
)

var (
	testOpeningV2 = pktLine("version 2\n") + pktLine("ls-refs\n") + pktLine("fetch\n") + flush
	testOpeningV0 = pktLine("e56497bb5f03a90a51293fc6d516788730953899 HEAD\x00multi_ack side-band-64k\n") +
		pktLine("e56497bb5f03a90a51293fc6d516788730953899 refs/heads/main\n") + flush
	testWantsV0 = pktLine("want e56497bb5f03a90a51293fc6d516788730953899 multi_ack side-band-64k\n") +
		flush +
		pktLine("have 11d731b83788cd556abea7b465c6bee52d89923c\n") +
		string(pktline.PktDone())
	testPackV0       = pktLine("NAK\n") + "PACK-v0"
	testPackfileV2   = pktLine("packfile\n") + pktLine("\x01PACK-v2") + flush
	testFetchRoundV2 = pktLine("command=fetch\n") + pktDelim + pktLine("have 11d731b83788cd556abea7b465c6bee52d89923c\n") + flush
)

func testAnswer(request, command int) string {
	return pktLine(fmt.Sprintf("answer %d:%d\n", request, command)) + flush
}

func testOpening(protocol string) string {
	if protocol == gitProtocolV2 {
		return testOpeningV2
	}
	return testOpeningV0
}

type fakeUploadPackRequest struct {
	mu                  sync.Mutex
	headers             http.Header
	body                []byte
	packetBeforeOpening bool
	ended               chan struct{}
}

func (r *fakeUploadPackRequest) record(p []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.body = append(r.body, p...)
}

func (r *fakeUploadPackRequest) Body() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return string(r.body)
}

// fakeUploadPack behaves like upload-pack behind Workhorse's full-duplex
// ssh-upload-pack endpoint: it answers before it has read the whole body.
type fakeUploadPack struct {
	t        *testing.T
	protocol string

	openingDelay                time.Duration
	endAfterCommands            map[int]int
	packetBeforeReopenedOpening bool

	mu       sync.Mutex
	requests []*fakeUploadPackRequest
}

func (f *fakeUploadPack) start() *httptest.Server {
	server := httptest.NewServer(http.HandlerFunc(f.handle))
	f.t.Cleanup(server.Close)
	return server
}

func (f *fakeUploadPack) register(headers http.Header) (int, *fakeUploadPackRequest) {
	f.mu.Lock()
	defer f.mu.Unlock()
	request := &fakeUploadPackRequest{headers: headers.Clone(), ended: make(chan struct{})}
	f.requests = append(f.requests, request)
	return len(f.requests) - 1, request
}

func (f *fakeUploadPack) Requests() []*fakeUploadPackRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*fakeUploadPackRequest(nil), f.requests...)
}

func (f *fakeUploadPack) waitForRequestEnd(t *testing.T, index int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(f.Requests()) > index }, sessionDeadline, time.Millisecond)
	select {
	case <-f.Requests()[index].ended:
	case <-time.After(sessionDeadline):
		require.FailNow(t, "request did not end", "request %d", index)
	}
}

func (f *fakeUploadPack) handle(w http.ResponseWriter, r *http.Request) {
	index, request := f.register(r.Header)
	defer close(request.ended)

	assert.NoError(f.t, http.NewResponseController(w).EnableFullDuplex())
	w.WriteHeader(http.StatusOK)
	flusher := w.(http.Flusher)
	flusher.Flush()

	var body io.Reader = &recordingReader{r: r.Body, request: request}
	if r.Header.Get(bodyFramingHeader) == bodyFramingV1 {
		body = &frameDecoder{r: r.Body, request: request}
	}

	if index > 0 && f.packetBeforeReopenedOpening {
		packet, err := pktline.ReadPacket(body)
		if err != nil {
			return
		}
		request.packetBeforeOpening = true
		body = io.MultiReader(bytes.NewReader(packet), body)
	}

	time.Sleep(f.openingDelay)
	_, _ = io.WriteString(w, testOpening(f.protocol))
	flusher.Flush()

	if f.protocol == gitProtocolV2 {
		f.serveV2(index, body, w, flusher)
	} else {
		f.serveV0(body, w)
	}
}

func (f *fakeUploadPack) serveV2(index int, body io.Reader, w io.Writer, flusher http.Flusher) {
	for command := 1; ; command++ {
		packets, ok := readTestCommand(body)
		if !ok {
			return
		}

		if strings.Contains(strings.Join(packets, ""), string(pktline.PktDone())) {
			_, _ = io.WriteString(w, testPackfileV2)
		} else {
			_, _ = io.WriteString(w, testAnswer(index, command))
		}
		flusher.Flush()

		if end, ok := f.endAfterCommands[index]; ok && end == command {
			return
		}
	}
}

func (f *fakeUploadPack) serveV0(body io.Reader, w io.Writer) {
	first := true
	for {
		packet, err := pktline.ReadPacket(body)
		if err != nil {
			return
		}
		if first && pktline.IsFlush(packet) {
			return
		}
		first = false
		if pktline.IsDone(packet) {
			// Record the flush the session writes after done.
			_, _ = pktline.ReadPacket(body)
			_, _ = io.WriteString(w, testPackV0)
			return
		}
	}
}

// readTestCommand returns false on a leading flush, which ends a v2 session,
// and on the end of the body.
func readTestCommand(body io.Reader) ([]string, bool) {
	var packets []string
	for {
		packet, err := pktline.ReadPacket(body)
		if err != nil {
			return nil, false
		}
		if pktline.IsFlush(packet) {
			return packets, len(packets) > 0
		}
		packets = append(packets, string(packet))
	}
}

type recordingReader struct {
	r       io.Reader
	request *fakeUploadPackRequest
}

func (r *recordingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.request.record(p[:n])
	return n, err
}

type frameDecoder struct {
	r         io.Reader
	request   *fakeUploadPackRequest
	remaining int
}

func (d *frameDecoder) Read(p []byte) (int, error) {
	for d.remaining == 0 {
		var header [frameHeaderLength]byte
		if _, err := io.ReadFull(d.r, header[:]); err != nil {
			return 0, err
		}
		switch header[0] {
		case frameTypeKeepalive:
		case frameTypeData:
			d.remaining = int(binary.BigEndian.Uint32(header[1:]))
		default:
			return 0, fmt.Errorf("unknown frame type 0x%02x", header[0])
		}
	}

	n, err := d.r.Read(p[:min(len(p), d.remaining)])
	d.remaining -= n
	d.request.record(p[:n])
	return n, err
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncBuffer) logEntries(t *testing.T, message string) []map[string]any {
	t.Helper()
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(b.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &entry), line)
		if entry["msg"] == message {
			entries = append(entries, entry)
		}
	}
	return entries
}

// blockingWriter holds the first write that contains marker for delay, like
// an SSH client that reads its output slowly.
type blockingWriter struct {
	syncBuffer
	marker  string
	delay   time.Duration
	blocked bool
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	if !w.blocked && bytes.Contains(p, []byte(w.marker)) {
		w.blocked = true
		time.Sleep(w.delay)
	}
	return w.syncBuffer.Write(p)
}

type outputWriter interface {
	io.Writer
	String() string
}

type pullSessionRun struct {
	t      *testing.T
	stdin  *io.PipeWriter
	output outputWriter
	logs   *syncBuffer
	cancel context.CancelFunc
	result chan error
}

type pullSessionOptions struct {
	protocol           string
	framing            string
	idleSplitAfter     time.Duration
	maxRequestAge      time.Duration
	idleSessionTimeout time.Duration
	output             outputWriter
}

func startPullSession(t *testing.T, cellURL string, opts pullSessionOptions) *pullSessionRun {
	t.Helper()
	response := cellsTestResponse(cellURL)
	response.SSHOverHTTPBodyFraming = opts.framing
	args := &commandargs.Shell{Env: sshenv.Env{GitProtocolVersion: opts.protocol}}
	gitClient, err := buildCellsGitClient(cellsTestConfig(t), response, args)
	require.NoError(t, err)

	stdinReader, stdin := io.Pipe()
	t.Cleanup(func() { _ = stdinReader.Close() })
	output := opts.output
	if output == nil {
		output = &syncBuffer{}
	}

	session := newPullSession(&readwriter.ReadWriter{In: stdinReader, Out: output}, gitClient, opts.protocol)
	session.idleSplitAfter = valueOr(opts.idleSplitAfter, time.Minute)
	session.maxRequestAge = valueOr(opts.maxRequestAge, time.Minute)
	session.idleSessionTimeout = valueOr(opts.idleSessionTimeout, time.Minute)

	return launchPullSession(t, session, stdin, output)
}

// startScriptedPullSession runs a session with framing on against an
// in-process uploadPack, with the default timeouts.
func startScriptedPullSession(t *testing.T, protocol string, output outputWriter, uploadPack func(context.Context, io.Reader) (*http.Response, error)) *pullSessionRun {
	t.Helper()
	stdinReader, stdin := io.Pipe()
	t.Cleanup(func() { _ = stdinReader.Close() })
	if output == nil {
		output = &syncBuffer{}
	}

	session := newPullSession(&readwriter.ReadWriter{In: stdinReader, Out: output}, &cellsGitClient{framing: true}, protocol)
	session.uploadPack = uploadPack

	return launchPullSession(t, session, stdin, output)
}

func launchPullSession(t *testing.T, session *pullSession, stdin *io.PipeWriter, output outputWriter) *pullSessionRun {
	t.Helper()
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(logs, nil))))
	t.Cleanup(cancel)

	run := &pullSessionRun{t: t, stdin: stdin, output: output, logs: logs, cancel: cancel, result: make(chan error, 1)}
	go func() { run.result <- session.run(ctx) }()

	return run
}

func valueOr(d, fallback time.Duration) time.Duration {
	if d == 0 {
		return fallback
	}
	return d
}

func (r *pullSessionRun) send(data string) {
	r.t.Helper()
	_, err := io.WriteString(r.stdin, data)
	require.NoError(r.t, err)
}

func (r *pullSessionRun) waitForOutput(want string) {
	r.t.Helper()
	require.Eventually(r.t, func() bool { return strings.Contains(r.output.String(), want) }, sessionDeadline, time.Millisecond,
		"output never contained %q", want)
}

func (r *pullSessionRun) wait() error {
	r.t.Helper()
	select {
	case err := <-r.result:
		return err
	case <-time.After(sessionDeadline):
		require.FailNow(r.t, "pull session did not return")
		return nil
	}
}

func assertRequestBodies(t *testing.T, server *fakeUploadPack, framing string, want ...string) {
	t.Helper()
	requests := server.Requests()
	bodies := make([]string, 0, len(requests))
	for _, request := range requests {
		bodies = append(bodies, request.Body())
		if framing == bodyFramingV1 {
			assert.Equal(t, []string{bodyFramingV1}, request.headers.Values(bodyFramingHeader))
		} else {
			assert.Empty(t, request.headers.Values(bodyFramingHeader))
		}
	}
	assert.Equal(t, want, bodies)
}

func TestPullSessionFastSessionsUseOneRequest(t *testing.T) {
	for _, tc := range []struct {
		desc       string
		protocol   string
		input      string
		wantBody   string
		wantOutput string
	}{
		{
			desc:       "protocol v2 ls-refs and fetch",
			protocol:   gitProtocolV2,
			input:      lsRefsV2Request + fetchV2Request,
			wantBody:   lsRefsV2Request + fetchV2Request,
			wantOutput: testOpeningV2 + testAnswer(0, 1) + testPackfileV2,
		},
		{
			desc:       "protocol v0 negotiation",
			protocol:   testProtocolV0,
			input:      testWantsV0,
			wantBody:   testWantsV0 + flush,
			wantOutput: testOpeningV0 + testPackV0,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			forBodyFramingVersions(t, func(t *testing.T, framing string) {
				server := &fakeUploadPack{t: t, protocol: tc.protocol}
				cell := server.start()
				run := startPullSession(t, cell.URL, pullSessionOptions{protocol: tc.protocol, framing: framing})

				// stdin stays open: the session returns at the end of the response
				// after done, as the single-request path does.
				run.send(tc.input)

				require.NoError(t, run.wait())
				assert.Equal(t, tc.wantOutput, run.output.String())
				assertRequestBodies(t, server, framing, tc.wantBody)
				assert.Empty(t, run.logs.logEntries(t, splitLogMessage))
			})
		})
	}
}

func TestPullSessionSplitsWhileClientPauses(t *testing.T) {
	for _, tc := range []struct {
		desc            string
		protocol        string
		beforePause     string
		afterPause      string
		waitBeforePause string
		wantBodies      []string
		wantOutput      string
	}{
		{
			desc:            "protocol v2 pause after ls-refs",
			protocol:        gitProtocolV2,
			beforePause:     lsRefsV2Request,
			waitBeforePause: testAnswer(0, 1),
			afterPause:      fetchV2Request,
			wantBodies:      []string{lsRefsV2Request + flush, fetchV2Request},
			wantOutput:      testOpeningV2 + testAnswer(0, 1) + testPackfileV2,
		},
		{
			desc:            "protocol v0 pause before the first want",
			protocol:        testProtocolV0,
			waitBeforePause: testOpeningV0,
			afterPause:      testWantsV0,
			wantBodies:      []string{flush, testWantsV0 + flush},
			wantOutput:      testOpeningV0 + testPackV0,
		},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			forBodyFramingVersions(t, func(t *testing.T, framing string) {
				server := &fakeUploadPack{t: t, protocol: tc.protocol, packetBeforeReopenedOpening: true}
				cell := server.start()
				run := startPullSession(t, cell.URL, pullSessionOptions{
					protocol:       tc.protocol,
					framing:        framing,
					idleSplitAfter: 50 * time.Millisecond,
				})

				if tc.beforePause != "" {
					run.send(tc.beforePause)
				}
				run.waitForOutput(tc.waitBeforePause)
				server.waitForRequestEnd(t, 0)
				run.send(tc.afterPause)

				require.NoError(t, run.wait())
				assert.Equal(t, tc.wantOutput, run.output.String())
				assertRequestBodies(t, server, framing, tc.wantBodies...)
				assert.True(t, server.Requests()[1].packetBeforeOpening)
				splits := run.logs.logEntries(t, splitLogMessage)
				require.Len(t, splits, 1)
				assert.Equal(t, "idle", splits[0]["split_reason"])
			})
		})
	}
}

func TestPullSessionClientEnd(t *testing.T) {
	for _, tc := range []struct {
		desc       string
		protocol   string
		input      string
		splitFirst bool
		end        string
		closeStdin bool
		wantBody   string
	}{
		{desc: "up-to-date protocol v2 fetch", protocol: gitProtocolV2, input: lsRefsV2Request, end: flush, closeStdin: true, wantBody: lsRefsV2Request + flush},
		{desc: "up-to-date protocol v0 fetch", protocol: testProtocolV0, end: flush, closeStdin: true, wantBody: flush},
		{desc: "protocol v2 end flush after a split", protocol: gitProtocolV2, input: lsRefsV2Request, splitFirst: true, end: flush, wantBody: lsRefsV2Request + flush},
		{desc: "protocol v0 EOF after a split", protocol: testProtocolV0, splitFirst: true, closeStdin: true, wantBody: flush},
		{desc: "protocol v2 EOF while a body is open", protocol: gitProtocolV2, input: lsRefsV2Request, closeStdin: true, wantBody: lsRefsV2Request},
		{desc: "protocol v0 input that is not a pkt-line", protocol: testProtocolV0, end: "garbage", wantBody: ""},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			server := &fakeUploadPack{t: t, protocol: tc.protocol}
			cell := server.start()
			idleSplitAfter := time.Minute
			if tc.splitFirst {
				idleSplitAfter = 50 * time.Millisecond
			}
			run := startPullSession(t, cell.URL, pullSessionOptions{protocol: tc.protocol, idleSplitAfter: idleSplitAfter})

			if tc.input != "" {
				run.send(tc.input)
			}
			if tc.splitFirst {
				server.waitForRequestEnd(t, 0)
			}
			if tc.end != "" {
				run.send(tc.end)
			}
			if tc.closeStdin {
				require.NoError(t, run.stdin.Close())
			}

			require.NoError(t, run.wait())
			assertRequestBodies(t, server, "", tc.wantBody)
		})
	}
}

func TestPullSessionAgeSplitKeepsCommandsWhole(t *testing.T) {
	const rounds = 8
	server := &fakeUploadPack{t: t, protocol: gitProtocolV2}
	cell := server.start()
	run := startPullSession(t, cell.URL, pullSessionOptions{protocol: gitProtocolV2, maxRequestAge: 100 * time.Millisecond})

	for round := 1; round <= rounds; round++ {
		run.send(testFetchRoundV2)
		require.Eventually(t, func() bool { return strings.Count(run.output.String(), "answer ") == round }, sessionDeadline, time.Millisecond)
		time.Sleep(30 * time.Millisecond)
	}
	run.send(flush)

	require.NoError(t, run.wait())
	requests := server.Requests()
	require.Greater(t, len(requests), 1)
	assert.Equal(t, rounds, countWholeCommands(t, requests, testFetchRoundV2))
	for _, split := range run.logs.logEntries(t, splitLogMessage) {
		assert.Equal(t, "age", split["split_reason"])
	}
}

func TestPullSessionNoSplitBeforeTheClientCanAnswer(t *testing.T) {
	for _, tc := range []struct {
		desc           string
		idleSplitAfter time.Duration
		maxRequestAge  time.Duration
	}{
		{desc: "protocol v0 ref list slower than the request age limit", maxRequestAge: 50 * time.Millisecond},
		{desc: "opening message slower than the idle limit", idleSplitAfter: 100 * time.Millisecond},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			server := &fakeUploadPack{t: t, protocol: testProtocolV0, openingDelay: 300 * time.Millisecond}
			cell := server.start()
			run := startPullSession(t, cell.URL, pullSessionOptions{
				protocol:       testProtocolV0,
				idleSplitAfter: tc.idleSplitAfter,
				maxRequestAge:  tc.maxRequestAge,
			})

			run.waitForOutput(testOpeningV0)
			run.send(testWantsV0)

			require.NoError(t, run.wait())
			assert.Equal(t, testOpeningV0+testPackV0, run.output.String())
			assertRequestBodies(t, server, "", testWantsV0+flush)
		})
	}
}

func TestPullSessionSlowClientOutputIsNotIdle(t *testing.T) {
	server := &fakeUploadPack{t: t, protocol: gitProtocolV2}
	cell := server.start()
	output := &blockingWriter{marker: "answer ", delay: 400 * time.Millisecond}
	run := startPullSession(t, cell.URL, pullSessionOptions{protocol: gitProtocolV2, idleSplitAfter: 100 * time.Millisecond, output: output})

	run.send(lsRefsV2Request)
	run.waitForOutput(testAnswer(0, 1))
	run.send(fetchV2Request)

	require.NoError(t, run.wait())
	assertRequestBodies(t, server, "", lsRefsV2Request+fetchV2Request)
}

func TestPullSessionTimerRace(t *testing.T) {
	const rounds = 30
	command := lsRefsV2Request
	server := &fakeUploadPack{t: t, protocol: gitProtocolV2}
	cell := server.start()
	run := startPullSession(t, cell.URL, pullSessionOptions{protocol: gitProtocolV2, idleSplitAfter: 5 * time.Millisecond})

	for round := 1; round <= rounds; round++ {
		run.send(command)
		require.Eventually(t, func() bool { return strings.Count(run.output.String(), "answer ") == round }, sessionDeadline, time.Millisecond)
		time.Sleep(time.Duration(round%10) * time.Millisecond)
	}
	run.send(flush)

	require.NoError(t, run.wait())
	assert.Equal(t, rounds, countWholeCommands(t, server.Requests(), command))
}

func countWholeCommands(t *testing.T, requests []*fakeUploadPackRequest, command string) int {
	t.Helper()
	total := 0
	for index, request := range requests {
		rest := request.Body()
		for strings.HasPrefix(rest, command) {
			rest = rest[len(command):]
			total++
		}
		assert.Contains(t, []string{"", flush}, rest, "request %d holds a partial command", index)
	}
	return total
}

func TestPullSessionResponseEndsWhileBodyOpen(t *testing.T) {
	// No fallback: the session ends like the single-request path does.
	server := &fakeUploadPack{t: t, protocol: gitProtocolV2, endAfterCommands: map[int]int{0: 1}}
	cell := server.start()
	run := startPullSession(t, cell.URL, pullSessionOptions{protocol: gitProtocolV2, framing: bodyFramingV1})

	run.send(lsRefsV2Request)

	require.NoError(t, run.wait())
	assert.Equal(t, testOpeningV2+testAnswer(0, 1), run.output.String())
	assert.Len(t, server.Requests(), 1)
}

func TestPullSessionRelaysFirstResponseUnchanged(t *testing.T) {
	for _, tc := range []struct {
		desc     string
		protocol string
		response string
	}{
		{desc: "empty body", protocol: gitProtocolV2, response: ""},
		{desc: "ERR packet without a flush", protocol: testProtocolV0, response: pktLine("ERR access denied\n")},
		{desc: "plain text", protocol: testProtocolV0, response: forbiddenMessage},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := startScriptedPullSession(t, tc.protocol, nil, func(context.Context, io.Reader) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(tc.response))}, nil
				})

				require.NoError(t, <-run.result)
				assert.Equal(t, tc.response, run.output.String())
				require.NoError(t, run.stdin.Close())
			})
		})
	}
}

type writeCounter struct {
	syncBuffer
	writes atomic.Int32
}

func (w *writeCounter) Write(p []byte) (int, error) {
	w.writes.Add(1)
	return w.syncBuffer.Write(p)
}

func TestPullSessionWritesTheOpeningMessageInChunks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var advertisement strings.Builder
		for i := range 100 {
			advertisement.WriteString(pktLine(fmt.Sprintf("%040d refs/heads/branch-%d\n", i, i)))
		}
		advertisement.WriteString("0000")

		output := &writeCounter{}
		run := startScriptedPullSession(t, testProtocolV0, output, func(context.Context, io.Reader) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(advertisement.String()))}, nil
		})

		synctest.Wait()
		assert.Equal(t, advertisement.String(), output.String())
		assert.Equal(t, int32(1), output.writes.Load())

		require.NoError(t, run.stdin.Close())
		require.NoError(t, <-run.result)
	})
}

type endlessResponse struct {
	ctx     context.Context
	opening string
}

func (r *endlessResponse) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.opening != "" {
		n := copy(p, r.opening)
		r.opening = r.opening[n:]
		return n, nil
	}
	return copy(p, pktLine("progress\n")), nil
}

type lateWriteDetector struct {
	returned  atomic.Bool
	lateWrite atomic.Bool
}

func (w *lateWriteDetector) Write(p []byte) (int, error) {
	time.Sleep(100 * time.Millisecond)
	if w.returned.Load() {
		w.lateWrite.Store(true)
	}
	return len(p), nil
}

func (w *lateWriteDetector) String() string { return "" }

func TestPullSessionWritesNothingToTheClientAfterCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		output := &lateWriteDetector{}
		run := startScriptedPullSession(t, gitProtocolV2, output, func(ctx context.Context, _ io.Reader) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(&endlessResponse{ctx: ctx, opening: testOpeningV2})}, nil
		})

		time.Sleep(time.Second)
		run.cancel()
		require.ErrorIs(t, <-run.result, context.Canceled)
		output.returned.Store(true)
		time.Sleep(time.Second)

		assert.False(t, output.lateWrite.Load())
		require.NoError(t, run.stdin.Close())
	})
}

func TestPullSessionReturnsContextErrorWhileWaitingForClient(t *testing.T) {
	server := &fakeUploadPack{t: t, protocol: gitProtocolV2}
	cell := server.start()
	run := startPullSession(t, cell.URL, pullSessionOptions{protocol: gitProtocolV2, idleSplitAfter: 50 * time.Millisecond})

	run.send(lsRefsV2Request)
	server.waitForRequestEnd(t, 0)
	run.cancel()

	require.ErrorIs(t, run.wait(), context.Canceled)
	assert.Len(t, server.Requests(), 1)
}

func TestPullSessionIdleSessionTimeout(t *testing.T) {
	for _, tc := range []struct {
		desc     string
		protocol string
		input    string
	}{
		{desc: "protocol v2 silent after ls-refs", protocol: gitProtocolV2, input: lsRefsV2Request},
		{desc: "protocol v0 silent after the ref list", protocol: testProtocolV0},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			server := &fakeUploadPack{t: t, protocol: tc.protocol}
			cell := server.start()
			run := startPullSession(t, cell.URL, pullSessionOptions{
				protocol:           tc.protocol,
				idleSplitAfter:     50 * time.Millisecond,
				idleSessionTimeout: 200 * time.Millisecond,
			})

			if tc.input != "" {
				run.send(tc.input)
			}

			require.NoError(t, run.wait())
			assert.Len(t, server.Requests(), 1)
		})
	}
}

type stalledReader struct{ err error }

func (r stalledReader) Read([]byte) (int, error) {
	time.Sleep(time.Second)
	return 0, r.err
}

func TestPullSessionReleasesBlockedBodyWriteOnFailure(t *testing.T) {
	manyWants := strings.Repeat(pktLine("want e56497bb5f03a90a51293fc6d516788730953899\n"), 20000)
	refused := &clientpkg.APIError{Msg: forbiddenMessage}

	t.Run("first request fails after the opening message", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			session := newPullSession(&readwriter.ReadWriter{In: strings.NewReader(manyWants), Out: io.Discard}, &cellsGitClient{}, testProtocolV0)
			session.uploadPack = func(context.Context, io.Reader) (*http.Response, error) {
				body := io.MultiReader(strings.NewReader(testOpeningV0), stalledReader{err: io.ErrUnexpectedEOF})
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body)}, nil
			}

			require.ErrorIs(t, session.run(context.Background()), io.ErrUnexpectedEOF)
		})
	})

	t.Run("reopened request is refused", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var requests int
			run := startScriptedPullSession(t, testProtocolV0, nil, func(_ context.Context, body io.Reader) (*http.Response, error) {
				requests++
				if requests > 1 {
					time.Sleep(time.Second)
					return nil, refused
				}
				responseReader, responseWriter := io.Pipe()
				go func() {
					_, _ = io.WriteString(responseWriter, testOpeningV0)
					_, _ = pktline.ReadPacket(&frameDecoder{r: body, request: &fakeUploadPackRequest{}})
					_ = responseWriter.Close()
				}()
				return &http.Response{StatusCode: http.StatusOK, Body: responseReader}, nil
			})

			time.Sleep(2 * defaultIdleSplitAfter)
			go func() { _, _ = io.WriteString(run.stdin, manyWants) }()

			require.ErrorIs(t, <-run.result, refused)
			assert.Equal(t, 2, requests)
			require.NoError(t, run.stdin.Close())
		})
	})
}

func TestCellsPullUsesIdleSplitSession(t *testing.T) {
	server := &fakeUploadPack{t: t, protocol: gitProtocolV2}
	cell := server.start()
	response := cellsTestResponse(cell.URL)
	response.SSHOverHTTPIdleSplit = idleSplitV1
	logs := &syncBuffer{}
	ctx := log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(logs, nil)))

	err := NewCellsPullCommand(
		cellsTestConfig(t),
		&readwriter.ReadWriter{Out: io.Discard, In: strings.NewReader(lsRefsV2Request + fetchV2Request)},
		&commandargs.Shell{Env: sshenv.Env{GitProtocolVersion: gitProtocolV2}},
		response,
	).Execute(ctx)

	require.NoError(t, err)
	entry := assertBodyFramingLog(t, []byte(logs.String()), "", "upload-pack")
	assert.True(t, entry["idle_split"].(bool))
	assert.Len(t, logs.logEntries(t, sessionEndMessage), 1)
}
