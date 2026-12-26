package sshd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"gitlab.com/gitlab-org/gitlab-shell/v14/client/testserver"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command/readwriter"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/config"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/console"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/metrics"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/sshenv"
	"gitlab.com/gitlab-org/labkit/v2/fields"
	"gitlab.com/gitlab-org/labkit/v2/log"
)

const discoverCmd = "discover"

type trackingCloser struct {
	closed    atomic.Bool
	closeOnce sync.Once
	onClose   func()
}

func (c *trackingCloser) Close() error {
	c.closed.Store(true)
	c.closeOnce.Do(func() {
		if c.onClose != nil {
			c.onClose()
		}
	})
	return nil
}

type fakeChannel struct {
	trackingCloser
	stdErr             io.ReadWriter
	stdOut             io.Writer
	sentRequestName    string
	sentRequestPayload []byte
}

func (f *fakeChannel) Read(_ []byte) (int, error) {
	return 0, nil
}

func (f *fakeChannel) Write(data []byte) (int, error) {
	return f.stdOut.Write(data)
}

func (f *fakeChannel) CloseWrite() error {
	return nil
}

func (f *fakeChannel) SendRequest(name string, _ bool, payload []byte) (bool, error) {
	f.sentRequestName = name
	f.sentRequestPayload = payload

	return true, nil
}

func (f *fakeChannel) Stderr() io.ReadWriter {
	return f.stdErr
}

var requests = []testserver.TestRequestHandler{
	{
		Path: "/api/v4/internal/discover",
		Handler: func(w http.ResponseWriter, _ *http.Request) {
			w.Write([]byte(`{"id": 1000, "name": "Test User", "username": "test-user"}`))
		},
	},
}

func TestHandleEnv(t *testing.T) {
	testCases := []struct {
		desc                    string
		payload                 []byte
		expectedErr             error
		expectedProtocolVersion string
		expectedResult          bool
	}{
		{
			desc:                    "invalid payload",
			payload:                 []byte("invalid"),
			expectedErr:             errors.New("ssh: unmarshal error for field Name of type envRequest"),
			expectedProtocolVersion: "1",
			expectedResult:          false,
		}, {
			desc:                    "valid payload",
			payload:                 ssh.Marshal(envRequest{Name: "GIT_PROTOCOL", Value: "2"}),
			expectedErr:             nil,
			expectedProtocolVersion: "2",
			expectedResult:          true,
		}, {
			desc:                    "valid payload with forbidden env var",
			payload:                 ssh.Marshal(envRequest{Name: "GIT_PROTOCOL_ENV", Value: "2"}),
			expectedErr:             nil,
			expectedProtocolVersion: "1",
			expectedResult:          true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			s := &session{gitProtocolVersion: "1"}
			r := &ssh.Request{Payload: tc.payload}

			shouldContinue, err := s.handleEnv(context.Background(), r)

			require.Equal(t, tc.expectedErr, err)
			require.Equal(t, tc.expectedResult, shouldContinue)
			require.Equal(t, tc.expectedProtocolVersion, s.gitProtocolVersion)
		})
	}
}

func TestHandleExec(t *testing.T) {
	testCases := []struct {
		desc               string
		payload            []byte
		expectedErr        error
		expectedExecCmd    string
		sentRequestName    string
		sentRequestPayload []byte
	}{
		{
			desc:            "invalid payload",
			payload:         []byte("invalid"),
			expectedErr:     errors.New("ssh: unmarshal error for field Command of type execRequest"),
			expectedExecCmd: "",
			sentRequestName: "",
		}, {
			desc:               "valid payload",
			payload:            ssh.Marshal(execRequest{Command: discoverCmd}),
			expectedErr:        nil,
			expectedExecCmd:    discoverCmd,
			sentRequestName:    "exit-status",
			sentRequestPayload: ssh.Marshal(exitStatusReq{ExitStatus: 0}),
		},
	}

	url := testserver.StartHTTPServer(t, requests)

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			sessions := []*session{
				{
					gitlabKeyID: "id",
					cfg:         &config.Config{GitlabURL: url},
				},
				{
					gitlabUsername: rootUser,
					cfg:            &config.Config{GitlabURL: url},
				},
				{
					gitlabKrb5Principal: "test@TEST.TEST",
					cfg:                 &config.Config{GitlabURL: url},
				},
			}
			for _, s := range sessions {
				stdErr := &bytes.Buffer{}
				stdOut := &bytes.Buffer{}
				f := &fakeChannel{stdErr: stdErr, stdOut: stdOut}
				r := &ssh.Request{Payload: tc.payload}

				s.channel = f
				shouldContinue := false
				_, err := s.handleExec(context.Background(), r)

				require.Equal(t, tc.expectedErr, err)
				require.False(t, shouldContinue)
				require.Equal(t, tc.sentRequestName, f.sentRequestName)
				require.Equal(t, tc.sentRequestPayload, f.sentRequestPayload)
			}
		})
	}
}

func TestHandleShell(t *testing.T) {
	testCases := []struct {
		desc                 string
		cmd                  string
		errMsg               string
		gitlabKeyID          string
		expectedOutString    string
		expectedErrString    string
		expectedExitCode     uint32
		expectedWrittenBytes int64
		expectedUsername     string
	}{
		{
			desc:              "fails to parse command",
			cmd:               `\`,
			errMsg:            "ERROR: Failed to parse command: Invalid SSH command: invalid command line string\n",
			gitlabKeyID:       rootUser,
			expectedErrString: "Invalid SSH command: invalid command line string",
			expectedExitCode:  128,
		},
		{
			desc:              "specified command is unknown",
			cmd:               "unknown-command",
			errMsg:            "ERROR: Unknown command: unknown-command\n",
			gitlabKeyID:       rootUser,
			expectedErrString: "Disallowed command",
			expectedExitCode:  128,
		},
		{
			desc:              "fails to parse command",
			cmd:               discoverCmd,
			gitlabKeyID:       "",
			errMsg:            "ERROR: Failed to get username: who='' is invalid\n",
			expectedErrString: "Failed to get username: who='' is invalid",
			expectedExitCode:  1,
		},
		{
			desc:                 "parses command",
			cmd:                  discoverCmd,
			errMsg:               "",
			gitlabKeyID:          rootUser,
			expectedOutString:    "Welcome to GitLab, @test-user!\n",
			expectedErrString:    "",
			expectedExitCode:     0,
			expectedWrittenBytes: 31,
			expectedUsername:     "test-user",
		},
	}

	url := testserver.StartHTTPServer(t, requests)

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			stdOut := &bytes.Buffer{}
			stdErr := &bytes.Buffer{}
			s := &session{
				gitlabKeyID: tc.gitlabKeyID,
				execCmd:     tc.cmd,
				channel:     &fakeChannel{stdErr: stdErr, stdOut: stdOut},
				cfg:         &config.Config{GitlabURL: url},
			}
			r := &ssh.Request{}

			ctxWithLogData, exitCode, err := s.handleShell(context.Background(), r)

			logInfo := extractLogDataFromContext(ctxWithLogData)

			if tc.expectedOutString != "" {
				require.Equal(t, tc.expectedOutString, stdOut.String())
			}

			if tc.expectedErrString != "" {
				require.Equal(t, tc.expectedErrString, err.Error())
			}

			require.Equal(t, tc.expectedExitCode, exitCode)
			require.Equal(t, tc.expectedWrittenBytes, logInfo.WrittenBytes)
			require.Equal(t, tc.expectedUsername, logInfo.Username)

			formattedErr := &bytes.Buffer{}
			if tc.errMsg != "" {
				console.DisplayWarningMessage(tc.errMsg, formattedErr)
				require.Equal(t, formattedErr.String(), stdErr.String())
			} else {
				require.Equal(t, tc.errMsg, stdErr.String())
			}
		})
	}
}

type stubCommand struct {
	fn func(context.Context) (context.Context, error)
}

func (c *stubCommand) Execute(ctx context.Context) (context.Context, error) {
	return c.fn(ctx)
}

type blockingReadWriter struct {
	*blockingWriter
}

func (b *blockingReadWriter) Read(_ []byte) (int, error) {
	return 0, io.EOF
}

func newWriteProgressTestSession(
	timeout time.Duration,
	ch *fakeChannel,
	conn *trackingCloser,
	fn func(context.Context, *readwriter.ReadWriter) (context.Context, error),
) *session {
	return &session{
		cfg: &config.Config{
			Server: config.ServerConfig{
				WriteProgressTimeout: config.YamlDuration(timeout),
			},
		},
		channel: ch,
		conn:    conn,
		started: time.Now(),
		commandFactory: func(_ sshenv.Env, rw *readwriter.ReadWriter) (command.Command, error) {
			return &stubCommand{
				fn: func(ctx context.Context) (context.Context, error) {
					return fn(ctx, rw)
				},
			}, nil
		},
	}
}

func requireNoStall(t *testing.T, ch *fakeChannel, conn *trackingCloser, initialStalls float64) {
	t.Helper()

	require.False(t, conn.closed.Load())
	require.False(t, ch.closed.Load())
	require.InDelta(t, initialStalls, testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal), 0.0001)
}

func TestHandleShellWriteProgressTimeoutStall(t *testing.T) {
	testCases := []struct {
		desc                 string
		blockStderr          bool
		ignoreWriteError     bool
		channelCloseUnblocks bool
		expectConnClosed     bool
	}{
		{
			desc:                 "stdout write stalls and channel close preserves connection",
			channelCloseUnblocks: true,
			expectConnClosed:     false,
		},
		{
			desc:                 "stderr write stalls and channel close preserves connection",
			blockStderr:          true,
			channelCloseUnblocks: true,
			expectConnClosed:     false,
		},
		{
			desc:                 "command ignores write error after stall",
			ignoreWriteError:     true,
			channelCloseUnblocks: true,
			expectConnClosed:     false,
		},
		{
			desc:                 "blocked write ignores channel close and falls back to closing connection",
			channelCloseUnblocks: false,
			expectConnClosed:     true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)

			bw := newBlockingWriter()
			connCloser := &trackingCloser{onClose: bw.close}

			var outW io.Writer = bw
			var errRW io.ReadWriter = &bytes.Buffer{}
			if tc.blockStderr {
				outW = &bytes.Buffer{}
				errRW = &blockingReadWriter{blockingWriter: bw}
			}

			ch := &fakeChannel{stdOut: outW, stdErr: errRW}
			if tc.channelCloseUnblocks {
				ch.onClose = bw.close
			}

			var cmdCtxCanceled atomic.Bool
			s := newWriteProgressTestSession(30*time.Millisecond, ch, connCloser, func(ctx context.Context, rw *readwriter.ReadWriter) (context.Context, error) {
				target := rw.Out
				if tc.blockStderr {
					target = rw.ErrOut
				}
				_, writeErr := target.Write([]byte("blocked output"))
				cmdCtxCanceled.Store(ctx.Err() != nil)
				if tc.ignoreWriteError {
					return ctx, nil
				}
				return ctx, writeErr
			})
			if tc.expectConnClosed {
				s.writeStallConnCloseGrace = 20 * time.Millisecond
			} else {
				s.writeStallConnCloseGrace = time.Second
			}

			logBuf := &syncBuffer{}
			ctx := log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(logBuf, nil)))

			_, exitCode, err := s.handleShell(ctx, &ssh.Request{})

			require.Equal(t, uint32(1), exitCode)
			require.ErrorIs(t, err, errWriteStall)
			require.True(t, cmdCtxCanceled.Load(), "command context should be canceled on write stall")
			require.Eventually(t, ch.closed.Load, time.Second, 5*time.Millisecond, "SSH channel should be closed on write stall")
			require.Equal(t, tc.expectConnClosed, connCloser.closed.Load(), "unexpected underlying SSH connection close state")
			require.InDelta(t, initialStalls+1, testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal), 0.0001)

			entry := findJSONLogByMessage(t, logBuf.Bytes(), "session: onWriteStall: write progress timeout exceeded, terminating session")
			require.Equal(t, "WARN", entry["level"])
			require.Equal(t, writeStallErrorType, entry[fields.ErrorType])
			require.Equal(t, "*sshd.stubCommand", entry["command"])
			require.InDelta(t, 0.03, entry["write_progress_timeout_s"], 0.0001)

			requireNoJSONLogWithMessage(t, logBuf.Bytes(), "session: handleShell: command executed successfully")
		})
	}
}

func TestHandleShellWriteProgressTimeoutBlockedChannelCloseFallsBackToConn(t *testing.T) {
	initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)

	chCloseRelease := make(chan struct{})
	var releaseChClose sync.Once
	unlockChClose := func() { releaseChClose.Do(func() { close(chCloseRelease) }) }
	t.Cleanup(unlockChClose)

	bw := newBlockingWriter()
	connCloser := &trackingCloser{onClose: func() {
		unlockChClose()
		bw.close()
	}}

	chCloseDone := make(chan struct{})
	ch := &fakeChannel{
		trackingCloser: trackingCloser{
			onClose: func() {
				defer close(chCloseDone)
				<-chCloseRelease
			},
		},
		stdOut: bw,
		stdErr: &bytes.Buffer{},
	}

	s := newWriteProgressTestSession(30*time.Millisecond, ch, connCloser, func(ctx context.Context, rw *readwriter.ReadWriter) (context.Context, error) {
		_, writeErr := rw.Out.Write([]byte("blocked output"))
		return ctx, writeErr
	})
	s.writeStallConnCloseGrace = 20 * time.Millisecond

	_, exitCode, err := s.handleShell(context.Background(), &ssh.Request{})

	require.Equal(t, uint32(1), exitCode)
	require.ErrorIs(t, err, errWriteStall)
	require.Eventually(t, ch.closed.Load, time.Second, 5*time.Millisecond, "SSH channel should be closed on write stall")
	require.True(t, connCloser.closed.Load(), "underlying SSH connection should close when channel Close blocks")
	require.InDelta(t, initialStalls+1, testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal), 0.0001)

	select {
	case <-chCloseDone:
	case <-time.After(time.Second):
		require.Fail(t, "blocked channel Close goroutine did not exit after connection close")
	}
}

func requireNoJSONLogWithMessage(t *testing.T, output []byte, msg string) {
	t.Helper()

	for _, line := range bytes.Split(bytes.TrimRight(output, "\n"), []byte("\n")) {
		if len(line) == 0 {
			continue
		}
		var rec map[string]any
		require.NoError(t, json.Unmarshal(line, &rec))
		require.NotEqual(t, msg, rec["msg"])
	}
}

func TestHandleShellWriteProgressNormalExitAndExternalCancelDoNotStall(t *testing.T) {
	t.Run("normal fast exit", func(t *testing.T) {
		initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)
		var out bytes.Buffer
		connCloser := &trackingCloser{}
		ch := &fakeChannel{stdOut: &out, stdErr: &bytes.Buffer{}}

		s := newWriteProgressTestSession(time.Second, ch, connCloser, func(ctx context.Context, rw *readwriter.ReadWriter) (context.Context, error) {
			_, err := rw.Out.Write([]byte("ok"))
			return ctx, err
		})

		ctxWithLogData, exitCode, err := s.handleShell(context.Background(), &ssh.Request{})

		require.NoError(t, err)
		require.Equal(t, uint32(0), exitCode)
		require.Equal(t, "ok", out.String())
		require.Equal(t, int64(len("ok")), extractLogDataFromContext(ctxWithLogData).WrittenBytes)
		requireNoStall(t, ch, connCloser, initialStalls)
	})

	t.Run("command error writes to stderr without stalling", func(t *testing.T) {
		initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)
		var stdErr bytes.Buffer
		connCloser := &trackingCloser{}
		ch := &fakeChannel{stdOut: &bytes.Buffer{}, stdErr: &stdErr}
		cmdErr := errors.New("command failed")

		s := newWriteProgressTestSession(time.Second, ch, connCloser, func(ctx context.Context, _ *readwriter.ReadWriter) (context.Context, error) {
			return ctx, cmdErr
		})

		_, exitCode, err := s.handleShell(context.Background(), &ssh.Request{})

		require.Equal(t, uint32(1), exitCode)
		require.ErrorIs(t, err, cmdErr)
		require.NotErrorIs(t, err, errWriteStall)
		formattedErr := &bytes.Buffer{}
		console.DisplayWarningMessage("ERROR: command failed\n", formattedErr)
		require.Equal(t, formattedErr.String(), stdErr.String())
		requireNoStall(t, ch, connCloser, initialStalls)
	})

	t.Run("external context cancel before timeout", func(t *testing.T) {
		initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)
		bw := newBlockingWriter()
		connCloser := &trackingCloser{}
		ch := &fakeChannel{stdOut: bw, stdErr: &bytes.Buffer{}}

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-bw.started
			cancel()
			bw.close()
		}()

		s := newWriteProgressTestSession(time.Second, ch, connCloser, func(cmdCtx context.Context, rw *readwriter.ReadWriter) (context.Context, error) {
			_, _ = rw.Out.Write([]byte("interrupted"))
			return cmdCtx, cmdCtx.Err()
		})

		_, exitCode, err := s.handleShell(ctx, &ssh.Request{})

		require.Equal(t, uint32(1), exitCode)
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, errWriteStall)
		requireNoStall(t, ch, connCloser, initialStalls)
	})

	for _, tc := range []struct {
		desc    string
		timeout time.Duration
	}{
		{desc: "timeout disabled when set to zero", timeout: 0},
		{desc: "timeout disabled when negative", timeout: -time.Second},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)
			pw := &pacedWriter{delay: 40 * time.Millisecond}
			connCloser := &trackingCloser{}
			ch := &fakeChannel{stdOut: pw, stdErr: &bytes.Buffer{}}

			s := newWriteProgressTestSession(tc.timeout, ch, connCloser, func(ctx context.Context, rw *readwriter.ReadWriter) (context.Context, error) {
				_, err := rw.Out.Write([]byte("slow-but-disabled"))
				return ctx, err
			})

			_, exitCode, err := s.handleShell(context.Background(), &ssh.Request{})

			require.NoError(t, err)
			require.Equal(t, uint32(0), exitCode)
			requireNoStall(t, ch, connCloser, initialStalls)
		})
	}
}
