package githttp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	httpclient "gitlab.com/gitlab-org/gitlab-shell/v14/client"
	"gitlab.com/gitlab-org/gitlab-shell/v14/client/testserver"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/command/readwriter"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/config"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/gitlabnet/accessverifier"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/pktline"
)

const (
	serviceName           = "git-test-pack"
	unexpectedResponseMsg = "unexpected git-test-pack response"
	repoUnavailableMsg    = "Remote repository is unavailable"
)

type capturedRequest struct {
	path    string
	headers http.Header
	body    []byte
}

func startCapturingServer(t *testing.T, responseBody string) (*httptest.Server, *capturedRequest) {
	t.Helper()
	captured := &capturedRequest{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured.path = r.URL.Path
		captured.headers = r.Header.Clone()
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		captured.body = body
		w.WriteHeader(http.StatusOK)
		_, err = w.Write([]byte(responseBody))
		assert.NoError(t, err)
	}))
	t.Cleanup(server.Close)
	return server, captured
}

func TestWithGitProtocolHeader(t *testing.T) {
	testCases := []struct {
		desc    string
		headers map[string]string
		version string
		want    map[string]string
	}{
		{
			desc:    "nil headers",
			version: testGitProtocolVersion,
			want:    map[string]string{gitProtocolHeader: testGitProtocolVersion},
		},
		{
			desc:    "existing headers are preserved and not mutated",
			headers: map[string]string{"Existing-Header": "value"},
			version: testGitProtocolVersion,
			want:    map[string]string{"Existing-Header": "value", gitProtocolHeader: testGitProtocolVersion},
		},
		{
			desc:    "empty version is set",
			headers: map[string]string{gitProtocolHeader: testGitProtocolVersion},
			want:    map[string]string{gitProtocolHeader: ""},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			originalHeaders := maps.Clone(tc.headers)

			result := withGitProtocolHeader(tc.headers, tc.version)

			assert.Equal(t, tc.want, result)
			assert.Equal(t, originalHeaders, tc.headers)
		})
	}
}

type fakeInfoRefsClient struct {
	response            *http.Response
	err                 error
	waitForCancellation bool
	gotService          string
	requestCtx          context.Context
}

func (c *fakeInfoRefsClient) InfoRefs(ctx context.Context, service string) (*http.Response, error) {
	c.gotService = service
	c.requestCtx = ctx
	if c.waitForCancellation {
		<-ctx.Done()
	}
	return c.response, c.err
}

type fakeGitHTTPCommand struct {
	readWriter  *readwriter.ReadWriter
	serviceName string
	httpPrefix  []byte
}

func (c fakeGitHTTPCommand) ForInfoRefs() (*readwriter.ReadWriter, string, []byte) {
	return c.readWriter, c.serviceName, c.httpPrefix
}

type trackingReadCloser struct {
	io.Reader
	closed bool
}

func (r *trackingReadCloser) Close() error {
	r.closed = true
	return nil
}

type failingWriter struct {
	err error
}

func (w failingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestRequestInfoRefs(t *testing.T) {
	prefix := []byte("service-prefix")
	payload := []byte("advertised refs")
	fullBody := slices.Concat(prefix, payload)

	for _, tc := range []struct {
		desc      string
		body      io.Reader
		clientErr error
		out       io.Writer
		wantOut   []byte
		wantErr   string
	}{
		{desc: "normal read", body: bytes.NewReader(fullBody), wantOut: payload},
		{desc: "one byte at a time", body: iotest.OneByteReader(bytes.NewReader(fullBody)), wantOut: payload},
		{desc: "rejects a mismatched prefix", body: bytes.NewReader([]byte("wrong-prefix!!")), wantErr: unexpectedResponseMsg},
		{desc: "rejects a truncated prefix", body: bytes.NewReader(prefix[:len(prefix)-1]), wantErr: unexpectedResponseMsg},
		{desc: "rejects an empty body", body: bytes.NewReader(nil), wantErr: unexpectedResponseMsg},
		{desc: "returns the request error unchanged", clientErr: errors.New("info/refs request failed"), wantErr: "info/refs request failed"},
		{desc: "returns the request API error unchanged", clientErr: &httpclient.APIError{Msg: repoUnavailableMsg}, wantErr: repoUnavailableMsg},
		{desc: "returns an output error", body: bytes.NewReader(fullBody), out: failingWriter{err: errors.New("write failed")}, wantErr: "write failed"},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			body := &trackingReadCloser{Reader: tc.body}
			output := &bytes.Buffer{}
			out := tc.out
			if out == nil {
				out = output
			}
			command := fakeGitHTTPCommand{
				readWriter:  &readwriter.ReadWriter{Out: out},
				serviceName: serviceName,
				httpPrefix:  prefix,
			}
			client := &fakeInfoRefsClient{response: &http.Response{Body: body}, err: tc.clientErr}

			err := requestInfoRefs(context.Background(), client, command, time.Second)

			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, tc.wantErr)
			}
			assert.Equal(t, tc.wantOut, output.Bytes())
			assert.Equal(t, serviceName, client.gotService)
			if tc.clientErr == nil {
				assert.True(t, body.closed)
			} else {
				assert.Same(t, tc.clientErr, err)
			}
		})
	}
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) {
	return f(p)
}

func TestRequestInfoRefsTimeout(t *testing.T) {
	const timeout = 100 * time.Millisecond
	const timedOutMsg = "git-test-pack info/refs timed out after 100ms"
	prefix := []byte("service-prefix")
	payload := []byte("advertised refs")

	t.Run("times out while waiting for the response headers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*timeout)
			defer cancel()
			client := &fakeInfoRefsClient{
				err:                 &httpclient.APIError{Msg: repoUnavailableMsg},
				waitForCancellation: true,
			}
			output := &bytes.Buffer{}
			command := fakeGitHTTPCommand{readWriter: &readwriter.ReadWriter{Out: output}, serviceName: serviceName, httpPrefix: prefix}
			start := time.Now()

			err := requestInfoRefs(ctx, client, command, timeout)

			require.EqualError(t, err, timedOutMsg)
			assert.Equal(t, timeout, time.Since(start))
			assert.Empty(t, output.Bytes())
		})
	})

	t.Run("returns the request error unchanged when the parent context is canceled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client := &fakeInfoRefsClient{
				err:                 &httpclient.APIError{Msg: repoUnavailableMsg},
				waitForCancellation: true,
			}
			output := &bytes.Buffer{}
			command := fakeGitHTTPCommand{readWriter: &readwriter.ReadWriter{Out: output}, serviceName: serviceName, httpPrefix: prefix}
			start := time.Now()
			go func() {
				time.Sleep(timeout / 2)
				cancel()
			}()

			err := requestInfoRefs(ctx, client, command, timeout)

			require.Same(t, client.err, err)
			assert.Equal(t, timeout/2, time.Since(start))
			assert.Empty(t, output.Bytes())
		})
	})

	for _, tc := range []struct {
		desc            string
		sentBeforeStall []byte
	}{
		{desc: "times out while waiting for the prefix", sentBeforeStall: nil},
		{desc: "times out while reading a partial prefix", sentBeforeStall: prefix[:1]},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*timeout)
				defer cancel()
				client := &fakeInfoRefsClient{}
				body := &trackingReadCloser{Reader: io.MultiReader(bytes.NewReader(tc.sentBeforeStall), readerFunc(func([]byte) (int, error) {
					<-client.requestCtx.Done()
					return 0, client.requestCtx.Err()
				}))}
				client.response = &http.Response{Body: body}
				output := &bytes.Buffer{}
				command := fakeGitHTTPCommand{readWriter: &readwriter.ReadWriter{Out: output}, serviceName: serviceName, httpPrefix: prefix}
				start := time.Now()

				err := requestInfoRefs(ctx, client, command, timeout)

				require.EqualError(t, err, timedOutMsg)
				assert.Equal(t, timeout, time.Since(start))
				assert.Empty(t, output.Bytes())
				assert.True(t, body.closed)
			})
		})
	}

	t.Run("rejects a complete prefix returned after the timer expires", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			prefixReader := bytes.NewReader(prefix)
			body := &trackingReadCloser{Reader: readerFunc(func(p []byte) (int, error) {
				time.Sleep(2 * timeout)
				return prefixReader.Read(p)
			})}
			client := &fakeInfoRefsClient{response: &http.Response{Body: body}}
			output := &bytes.Buffer{}
			command := fakeGitHTTPCommand{readWriter: &readwriter.ReadWriter{Out: output}, serviceName: serviceName, httpPrefix: prefix}

			err := requestInfoRefs(context.Background(), client, command, timeout)

			require.EqualError(t, err, timedOutMsg)
			assert.Empty(t, output.Bytes())
			assert.True(t, body.closed)
		})
	})

	t.Run("does not time out while copying the payload", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client := &fakeInfoRefsClient{}
			payloadReader := bytes.NewReader(payload)
			body := &trackingReadCloser{Reader: io.MultiReader(bytes.NewReader(prefix), readerFunc(func(p []byte) (int, error) {
				time.Sleep(2 * timeout)
				if err := client.requestCtx.Err(); err != nil {
					return 0, err
				}
				return payloadReader.Read(p)
			}))}
			client.response = &http.Response{Body: body}
			output := &bytes.Buffer{}
			command := fakeGitHTTPCommand{readWriter: &readwriter.ReadWriter{Out: output}, serviceName: serviceName, httpPrefix: prefix}

			err := requestInfoRefs(context.Background(), client, command, timeout)

			require.NoError(t, err)
			assert.Equal(t, payload, output.Bytes())
			assert.True(t, body.closed)
		})
	})
}

type executableCommand interface {
	Execute(context.Context) error
}

func TestExecuteBoundsInfoRefsByReadTimeout(t *testing.T) {
	for _, command := range []struct {
		service    string
		httpPrefix []byte
		build      func(*config.Config, *readwriter.ReadWriter, *accessverifier.Response) executableCommand
	}{
		{
			service:    pullService,
			httpPrefix: uploadPackHTTPPrefix,
			build: func(cfg *config.Config, rw *readwriter.ReadWriter, response *accessverifier.Response) executableCommand {
				return &PullCommand{Config: cfg, ReadWriter: rw, Response: response}
			},
		},
		{
			service:    pushService,
			httpPrefix: receivePackHTTPPrefix,
			build: func(cfg *config.Config, rw *readwriter.ReadWriter, response *accessverifier.Response) executableCommand {
				return &PushCommand{Config: cfg, ReadWriter: rw, Response: response}
			},
		},
	} {
		t.Run(command.service, func(t *testing.T) {
			t.Parallel()

			for _, tc := range []struct {
				desc               string
				readTimeoutSeconds uint64
				prefixStall        time.Duration
				wantErr            string
				wantOut            string
			}{
				{
					desc:               "configured read_timeout cancels a stalled prefix",
					readTimeoutSeconds: 1,
					prefixStall:        time.Minute,
					wantErr:            command.service + " info/refs timed out after 1s",
				},
				{
					desc:        "zero read_timeout falls back to the default",
					prefixStall: 100 * time.Millisecond,
					wantOut:     infoRefsWithoutPrefix,
				},
			} {
				t.Run(tc.desc, func(t *testing.T) {
					t.Parallel()

					url := testserver.StartHTTPServer(t, []testserver.TestRequestHandler{
						{
							Path: testInfoRefsPath,
							Handler: func(w http.ResponseWriter, r *http.Request) {
								w.WriteHeader(http.StatusOK)
								w.(http.Flusher).Flush()

								select {
								case <-r.Context().Done():
									return
								case <-time.After(tc.prefixStall):
								}

								_, err := w.Write(slices.Concat(command.httpPrefix, []byte(infoRefsWithoutPrefix)))
								assert.NoError(t, err)
							},
						},
						{
							Path: "/" + command.service,
							Handler: func(_ http.ResponseWriter, r *http.Request) {
								_, err := io.Copy(io.Discard, r.Body)
								assert.NoError(t, err)
							},
						},
					})
					output := &bytes.Buffer{}
					cmd := command.build(
						&config.Config{HTTPSettings: config.HTTPSettingsConfig{ReadTimeoutSeconds: tc.readTimeoutSeconds}},
						&readwriter.ReadWriter{Out: output, In: strings.NewReader(flush)},
						&accessverifier.Response{Payload: accessverifier.CustomPayload{Data: accessverifier.CustomPayloadData{PrimaryRepo: url}}},
					)

					start := time.Now()

					err := cmd.Execute(context.Background())

					if tc.wantErr == "" {
						require.NoError(t, err)
					} else {
						require.EqualError(t, err, tc.wantErr)
						elapsed := time.Since(start)
						assert.GreaterOrEqual(t, elapsed, time.Duration(tc.readTimeoutSeconds)*time.Second)
						assert.Less(t, elapsed, 10*time.Second)
					}
					assert.Equal(t, tc.wantOut, output.String())
				})
			}
		})
	}
}

func TestReadReceivePackRequestForwardsPackOnlyWhenNeeded(t *testing.T) {
	const refName = " refs/heads/debug"
	const flush = "0000"
	const packData = "PACK-data"
	sha1Delete := pktLine(strings.Repeat("a", 40) + " " + strings.Repeat("0", 40) + refName)
	sha256Delete := pktLine(strings.Repeat("a", 64) + " " + strings.Repeat("0", 64) + refName)
	sha256Update := pktLine(strings.Repeat("a", 64) + " " + strings.Repeat("b", 64) + refName)
	sha1Shallow := pktLine("shallow " + strings.Repeat("a", 40) + "\n")
	sha256Shallow := pktLine("shallow " + strings.Repeat("a", 64) + "\n")
	sha1Caps := "\x00 report-status-v2 side-band-64k push-options object-format=sha1 agent=git/2.50.0"
	sha256Caps := "\x00 report-status-v2 side-band-64k push-options object-format=sha256 agent=git/2.50.0"
	sha1DeleteWithOptions := pktLine(strings.Repeat("a", 40) + " " + strings.Repeat("0", 40) + refName + sha1Caps)
	sha256DeleteWithOptions := pktLine(strings.Repeat("a", 64) + " " + strings.Repeat("0", 64) + refName + sha256Caps)
	sha256UpdateWithOptions := pktLine(strings.Repeat("a", 64) + " " + strings.Repeat("b", 64) + refName + sha256Caps)
	ciSkip := pktLine("ci.skip")

	for _, tc := range []struct {
		desc         string
		request      string
		wantPackData bool
	}{
		{desc: "SHA-1 deletion", request: sha1Delete + flush},
		{desc: "SHA-256 deletion", request: sha256Delete + flush},
		{desc: "SHA-1 shallow clone deletion", request: sha1Shallow + sha1Delete + flush},
		{desc: "SHA-256 shallow clone deletion", request: sha256Shallow + sha256Delete + flush},
		{desc: "SHA-256 update forwards pack data read with commands", request: sha256Update + flush, wantPackData: true},
		{desc: "SHA-1 deletion with push options", request: sha1DeleteWithOptions + flush + ciSkip + flush},
		{desc: "SHA-256 deletion with push options", request: sha256DeleteWithOptions + flush + ciSkip + flush},
		{desc: "shallow clone deletion with push options", request: sha1Shallow + sha1DeleteWithOptions + flush + ciSkip + flush},
		{desc: "deletion with an empty push options list", request: sha1DeleteWithOptions + flush + flush},
		{desc: "SHA-256 update with push options forwards pack data read with commands", request: sha256UpdateWithOptions + flush + ciSkip + flush, wantPackData: true},
		{desc: "honors push options on the second command like receive-pack", request: sha1Delete + sha1DeleteWithOptions + flush + ciSkip + flush},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			release := make(chan struct{})
			defer close(release)

			// Keep commands and pack in one reader to catch read-ahead data loss.
			var in io.Reader = strings.NewReader(tc.request + packData)
			if !tc.wantPackData {
				in = io.MultiReader(strings.NewReader(tc.request), readerFunc(func([]byte) (int, error) {
					<-release
					return 0, io.EOF
				}))
			}
			w := &recordingBodyWriter{t: t}
			done := make(chan struct{})
			go func() {
				defer close(done)
				readReceivePackRequest(in, w)
			}()

			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("readReceivePackRequest blocked waiting for pack data")
			}

			wantBody := tc.request
			if tc.wantPackData {
				wantBody += packData
			}
			assert.Equal(t, wantBody, string(w.Bytes()))
			assert.True(t, w.closed)
			assert.NoError(t, w.closeErr)
		})
	}
}

var (
	debugRefUpdatePacket   = pktLine(strings.Repeat("a", 40) + " " + strings.Repeat("b", 40) + " refs/heads/debug")
	debugRefDeletionPacket = pktLine(strings.Repeat("a", 40) + " " + strings.Repeat("0", 40) + " refs/heads/debug\x00 report-status-v2 push-options")
)

const (
	// Requests the pkt-line scanner cannot parse, shared by the push and pull
	// read-error tests.
	truncatedPacketRequest = "0010abc"
	invalidLengthRequest   = "zzzz"

	// scannerDecodeLength is the error text the splitter returns for a length
	// prefix that is not hexadecimal.
	scannerDecodeLength = "decode length"
)

func TestReadReceivePackRequestReadErrors(t *testing.T) {
	for _, tc := range []struct {
		desc     string
		request  string
		wantBody string
		wantErr  error
	}{
		{desc: "truncated packet", request: truncatedPacketRequest, wantErr: io.ErrUnexpectedEOF},
		{desc: "length header only", request: "0010", wantErr: io.ErrUnexpectedEOF},
		{desc: "invalid length prefix", request: invalidLengthRequest, wantErr: strconv.ErrSyntax},
		{desc: "partial length prefix", request: "00", wantErr: io.ErrUnexpectedEOF},
		{desc: "empty input", request: "", wantErr: io.ErrUnexpectedEOF},
		{desc: "missing flush", request: debugRefUpdatePacket, wantBody: debugRefUpdatePacket, wantErr: io.ErrUnexpectedEOF},
		{desc: "missing push options flush", request: debugRefDeletionPacket + "0000" + pktLine("ci.skip"), wantBody: debugRefDeletionPacket + "0000" + pktLine("ci.skip"), wantErr: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			w := &recordingBodyWriter{t: t}

			readReceivePackRequest(strings.NewReader(tc.request), w)

			assert.True(t, w.closed)
			require.ErrorIs(t, w.closeErr, tc.wantErr)
			assert.Equal(t, tc.wantBody, string(w.Bytes()))
		})
	}
}

func TestReadReceivePackRequestWriteErrors(t *testing.T) {
	for _, tc := range []struct {
		desc        string
		request     string
		failAtWrite int
		wantBody    string
	}{
		{desc: "command phase", request: debugRefUpdatePacket + debugRefUpdatePacket + "0000", failAtWrite: 1},
		{desc: "pack phase", request: debugRefUpdatePacket + "0000" + "PACK-data", failAtWrite: 3, wantBody: debugRefUpdatePacket + "0000"},
		{desc: "push options phase", request: debugRefDeletionPacket + "0000" + pktLine("ci.skip") + "0000", failAtWrite: 3, wantBody: debugRefDeletionPacket + "0000"},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			writeErr := errors.New("body failed")
			w := &recordingBodyWriter{t: t, writeErr: writeErr, failAtWrite: tc.failAtWrite}

			readReceivePackRequest(strings.NewReader(tc.request), w)

			assert.True(t, w.closed)
			require.ErrorIs(t, w.closeErr, writeErr)
			assert.Equal(t, tc.failAtWrite, w.Writes())
			assert.Equal(t, tc.wantBody, string(w.Bytes()))
		})
	}
}

// The pull path has to report a request the pkt-line scanner could not parse,
// the way readReceivePackRequest does for a push. Closing the body as if the
// request were complete sends the primary a truncated negotiation that looks
// finished, and the failure shows up only as a confusing server-side error.
func TestReadUploadPackRequestReadErrors(t *testing.T) {
	wantPacket := pktLine("want " + strings.Repeat("a", 40) + " multi_ack\n")

	for _, tc := range []struct {
		desc     string
		request  string
		wantBody string
		wantErr  string
	}{
		{desc: "truncated packet", request: truncatedPacketRequest, wantErr: "less than 16 bytes"},
		{desc: "invalid length prefix", request: invalidLengthRequest, wantErr: scannerDecodeLength},
		{desc: "partial length prefix", request: "00", wantErr: "incomplete length prefix"},
		{desc: "error after a complete packet", request: wantPacket + invalidLengthRequest, wantBody: wantPacket, wantErr: scannerDecodeLength},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			w := &recordingBodyWriter{t: t}

			readUploadPackRequest(strings.NewReader(tc.request), w)

			assert.True(t, w.closed)
			require.Error(t, w.closeErr)
			assert.Contains(t, w.closeErr.Error(), tc.wantErr)
			assert.Equal(t, tc.wantBody, string(w.Bytes()))
		})
	}
}

// A request that ends at a packet boundary is complete: the client either sent
// `done` or ended its input, and the body closes without an error.
func TestReadUploadPackRequestCompleteRequestClosesCleanly(t *testing.T) {
	wantPacket := pktLine("want " + strings.Repeat("a", 40) + " multi_ack\n")
	done := string(pktline.PktDone())

	for _, tc := range []struct {
		desc    string
		request string
	}{
		{desc: "done ends the request", request: wantPacket + "0000" + done + "trailing"},
		{desc: "input ends without done", request: wantPacket + "0000"},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			w := &recordingBodyWriter{t: t}

			readUploadPackRequest(strings.NewReader(tc.request), w)

			assert.True(t, w.closed)
			require.NoError(t, w.closeErr)
		})
	}
}

// The client-visible effect: when the scanner cannot parse the request, the
// request body fails, so the caller sees the error instead of a request that
// was sent as if it were complete.
func TestPipeRequestPropagatesUploadPackScanError(t *testing.T) {
	requestFn := func(_ context.Context, body io.Reader) (*http.Response, error) {
		if _, err := io.Copy(io.Discard, body); err != nil {
			return nil, err
		}

		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
	}

	for _, tc := range []struct {
		desc    string
		request string
	}{
		{desc: "malformed length prefix", request: invalidLengthRequest},
		{desc: "truncated packet in the request body", request: truncatedPacketRequest},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			rw := &readwriter.ReadWriter{In: strings.NewReader(tc.request), Out: io.Discard}

			err := pipeRequest(context.Background(), rw, readUploadPackRequest, requestFn)

			require.Error(t, err)
			assert.Contains(t, err.Error(), "pktLineSplitter")
		})
	}
}

// Control: a complete request is sent and the call succeeds.
func TestPipeRequestSendsCompleteUploadPackRequest(t *testing.T) {
	wantPacket := pktLine("want " + strings.Repeat("a", 40) + " multi_ack\n")
	var sent []byte

	requestFn := func(_ context.Context, body io.Reader) (*http.Response, error) {
		var err error
		sent, err = io.ReadAll(body)
		if err != nil {
			return nil, err
		}

		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
	}

	rw := &readwriter.ReadWriter{
		In:  strings.NewReader(wantPacket + "0000" + string(pktline.PktDone())),
		Out: io.Discard,
	}

	require.NoError(t, pipeRequest(context.Background(), rw, readUploadPackRequest, requestFn))
	assert.Equal(t, wantPacket+"0000"+string(pktline.PktDone())+"0000", string(sent))
}
