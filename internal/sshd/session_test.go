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

type fakeChannel struct {
	stdErr             io.ReadWriter
	stdOut             io.ReadWriter
	sentRequestName    string
	sentRequestPayload []byte
}

func (f *fakeChannel) Read(_ []byte) (int, error) {
	return 0, nil
}

func (f *fakeChannel) Write(data []byte) (int, error) {
	return f.stdOut.Write(data)
}

func (f *fakeChannel) Close() error {
	return nil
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

type blockingChannel struct {
	out    io.Writer
	errOut io.ReadWriter
	closed atomic.Bool

	mu                 sync.Mutex
	sentRequestName    string
	sentRequestPayload []byte
	onClose            func()
	closeOnce          sync.Once
}

func (c *blockingChannel) Read(_ []byte) (int, error) {
	return 0, io.EOF
}

func (c *blockingChannel) Write(data []byte) (int, error) {
	return c.out.Write(data)
}

func (c *blockingChannel) Close() error {
	c.closed.Store(true)
	c.closeOnce.Do(func() {
		if c.onClose != nil {
			c.onClose()
		}
	})
	return nil
}

func (c *blockingChannel) CloseWrite() error {
	return nil
}

func (c *blockingChannel) SendRequest(name string, _ bool, payload []byte) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sentRequestName = name
	c.sentRequestPayload = payload
	return true, nil
}

func (c *blockingChannel) Stderr() io.ReadWriter {
	return c.errOut
}

type blockingReadWriter struct {
	*blockingWriter
}

func (b *blockingReadWriter) Read(_ []byte) (int, error) {
	return 0, io.EOF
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

			var chOnClose func()
			if tc.channelCloseUnblocks {
				chOnClose = bw.close
			}
			ch := &blockingChannel{
				out:     outW,
				errOut:  errRW,
				onClose: chOnClose,
			}

			var cmdCtxCanceled atomic.Bool
			s := &session{
				cfg: &config.Config{
					Server: config.ServerConfig{
						WriteProgressTimeout: config.YamlDuration(30 * time.Millisecond),
					},
				},
				channel:                  ch,
				conn:                     connCloser,
				started:                  time.Now(),
				writeStallConnCloseGrace: 20 * time.Millisecond,
				commandFactory: func(_ sshenv.Env, rw *readwriter.ReadWriter) (command.Command, error) {
					return &stubCommand{
						fn: func(ctx context.Context) (context.Context, error) {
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
						},
					}, nil
				},
			}

			logBuf := &syncBuffer{}
			ctx := log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(logBuf, nil)))

			_, exitCode, err := s.handleShell(ctx, &ssh.Request{})

			require.Equal(t, uint32(1), exitCode)
			require.ErrorIs(t, err, errWriteStall)
			require.True(t, cmdCtxCanceled.Load(), "command context should be canceled on write stall")
			require.True(t, ch.closed.Load(), "SSH channel should be closed on write stall")
			require.Equal(t, tc.expectConnClosed, connCloser.closed.Load(), "unexpected underlying SSH connection close state")
			require.InDelta(t, initialStalls+1, testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal), 0.0001)

			entry := findJSONLogByMessage(t, logBuf.Bytes(), "session: handleShell: write progress timeout exceeded, terminating session")
			require.Equal(t, "WARN", entry["level"])
			require.Equal(t, writeStallErrorType, entry[fields.ErrorType])
			require.Equal(t, "*sshd.stubCommand", entry["command"])
			require.InDelta(t, 0.03, entry["write_progress_timeout_s"], 0.0001)

			requireNoJSONLogWithMessage(t, logBuf.Bytes(), "session: handleShell: command executed successfully")
		})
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

func TestHandleShellWriteProgressActiveWritesDoNotStall(t *testing.T) {
	initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)

	pw := &pacedWriter{delay: 15 * time.Millisecond}
	connCloser := &trackingCloser{}
	ch := &blockingChannel{
		out:    pw,
		errOut: &bytes.Buffer{},
	}

	const writes = 10
	chunk := []byte("streaming-chunk\n")

	s := &session{
		cfg: &config.Config{
			Server: config.ServerConfig{
				WriteProgressTimeout: config.YamlDuration(60 * time.Millisecond),
			},
		},
		channel: ch,
		conn:    connCloser,
		started: time.Now(),
		commandFactory: func(_ sshenv.Env, rw *readwriter.ReadWriter) (command.Command, error) {
			return &stubCommand{
				fn: func(ctx context.Context) (context.Context, error) {
					for range writes {
						if _, err := rw.Out.Write(chunk); err != nil {
							return ctx, err
						}
					}
					return ctx, nil
				},
			}, nil
		},
	}

	ctxWithLogData, exitCode, err := s.handleShell(context.Background(), &ssh.Request{})

	require.NoError(t, err)
	require.Equal(t, uint32(0), exitCode)
	require.False(t, connCloser.closed.Load())
	require.False(t, ch.closed.Load())
	require.InDelta(t, initialStalls, testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal), 0.0001)
	require.Equal(t, int64(writes*len(chunk)), extractLogDataFromContext(ctxWithLogData).WrittenBytes)
}

func TestHandleShellWriteProgressNormalExitAndExternalCancelDoNotStall(t *testing.T) {
	t.Run("normal fast exit", func(t *testing.T) {
		initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)
		var out bytes.Buffer
		connCloser := &trackingCloser{}
		ch := &blockingChannel{out: &out, errOut: &bytes.Buffer{}}

		s := &session{
			cfg: &config.Config{
				Server: config.ServerConfig{
					WriteProgressTimeout: config.YamlDuration(50 * time.Millisecond),
				},
			},
			channel: ch,
			conn:    connCloser,
			started: time.Now(),
			commandFactory: func(_ sshenv.Env, rw *readwriter.ReadWriter) (command.Command, error) {
				return &stubCommand{
					fn: func(ctx context.Context) (context.Context, error) {
						_, err := rw.Out.Write([]byte("ok"))
						return ctx, err
					},
				}, nil
			},
		}

		_, exitCode, err := s.handleShell(context.Background(), &ssh.Request{})

		require.NoError(t, err)
		require.Equal(t, uint32(0), exitCode)
		require.Equal(t, "ok", out.String())
		require.False(t, connCloser.closed.Load())
		require.False(t, ch.closed.Load())
		require.InDelta(t, initialStalls, testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal), 0.0001)
	})

	t.Run("external context cancel before timeout", func(t *testing.T) {
		initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)
		bw := newBlockingWriter()
		connCloser := &trackingCloser{}
		ch := &blockingChannel{out: bw, errOut: &bytes.Buffer{}}

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-bw.started
			cancel()
			bw.close()
		}()

		s := &session{
			cfg: &config.Config{
				Server: config.ServerConfig{
					WriteProgressTimeout: config.YamlDuration(200 * time.Millisecond),
				},
			},
			channel: ch,
			conn:    connCloser,
			started: time.Now(),
			commandFactory: func(_ sshenv.Env, rw *readwriter.ReadWriter) (command.Command, error) {
				return &stubCommand{
					fn: func(cmdCtx context.Context) (context.Context, error) {
						_, _ = rw.Out.Write([]byte("interrupted"))
						return cmdCtx, cmdCtx.Err()
					},
				}, nil
			},
		}

		_, exitCode, err := s.handleShell(ctx, &ssh.Request{})

		require.Equal(t, uint32(1), exitCode)
		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, errWriteStall)
		require.False(t, connCloser.closed.Load())
		require.False(t, ch.closed.Load())
		require.InDelta(t, initialStalls, testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal), 0.0001)
	})

	t.Run("timeout disabled when set to zero", func(t *testing.T) {
		initialStalls := testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal)
		pw := &pacedWriter{delay: 40 * time.Millisecond}
		connCloser := &trackingCloser{}
		ch := &blockingChannel{out: pw, errOut: &bytes.Buffer{}}

		s := &session{
			cfg: &config.Config{
				Server: config.ServerConfig{
					WriteProgressTimeout: 0,
				},
			},
			channel: ch,
			conn:    connCloser,
			started: time.Now(),
			commandFactory: func(_ sshenv.Env, rw *readwriter.ReadWriter) (command.Command, error) {
				return &stubCommand{
					fn: func(ctx context.Context) (context.Context, error) {
						_, err := rw.Out.Write([]byte("slow-but-disabled"))
						return ctx, err
					},
				}, nil
			},
		}

		_, exitCode, err := s.handleShell(context.Background(), &ssh.Request{})

		require.NoError(t, err)
		require.Equal(t, uint32(0), exitCode)
		require.False(t, connCloser.closed.Load())
		require.False(t, ch.closed.Load())
		require.InDelta(t, initialStalls, testutil.ToFloat64(metrics.SshdWriteStallSessionsTotal), 0.0001)
	})
}
