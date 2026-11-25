package client

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// startBalancer starts a layer 4 round-robin balancer, like a Kubernetes
// Service, over a backend that always answers 502 and a healthy one. The first
// connection goes to the bad backend.
func startBalancer(t *testing.T) (url string, badHits, goodHits *atomic.Int64) {
	t.Helper()

	badHits, goodHits = &atomic.Int64{}, &atomic.Int64{}
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		badHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(bad.Close)
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		goodHits.Add(1)
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(good.Close)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	backends := []string{bad.Listener.Addr().String(), good.Listener.Addr().String()}
	go func() {
		for i := 0; ; i++ {
			in, err := listener.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", backends[i%len(backends)])
			if err != nil {
				_ = in.Close()
				continue
			}
			go func() { _, _ = io.Copy(out, in); _ = out.Close() }()
			go func() { _, _ = io.Copy(in, out); _ = in.Close() }()
		}
	}()

	return "http://" + listener.Addr().String(), badHits, goodHits
}

func TestRetryAfterServerErrorUsesNewConnection(t *testing.T) {
	url, badHits, goodHits := startBalancer(t)

	httpClient, err := NewHTTPClientWithOpts(url, "", "", "", 5, []HTTPClientOpt{
		WithHTTPRetryOpts(10*time.Millisecond, 10*time.Millisecond, 2),
	})
	require.NoError(t, err)
	gitlabClient, err := NewGitlabNetClient("", "", "secret", httpClient)
	require.NoError(t, err)

	response, err := gitlabClient.Get(context.Background(), "/check")
	require.NoError(t, err)
	_ = response.Body.Close()

	require.Equal(t, http.StatusOK, response.StatusCode)
	require.EqualValues(t, 1, badHits.Load())
	require.EqualValues(t, 1, goodHits.Load())
}
