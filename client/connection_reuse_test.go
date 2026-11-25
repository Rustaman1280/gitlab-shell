package client

import (
	"context"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	reuseRounds      = 10
	reuseConcurrency = 20
)

// startCountingServer serves {} over scheme and returns its GitLab URL, a CA
// file (https only) and a counter of accepted connections.
func startCountingServer(t *testing.T, scheme string) (string, string, *atomic.Int64) {
	t.Helper()

	var newConns atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	t.Cleanup(srv.Close)

	switch scheme {
	case "unix":
		// t.TempDir() paths can exceed the unix socket path limit (104 bytes on macOS).
		socketDir, err := os.MkdirTemp("", "http")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, os.RemoveAll(socketDir)) })
		socket := filepath.Join(socketDir, "gitlab.sock")
		listener, err := net.Listen("unix", socket)
		require.NoError(t, err)
		srv.Listener = listener
		srv.Start()
		return unixSocketProtocol + socket, "", &newConns
	case "https":
		srv.StartTLS()
		caFile := filepath.Join(t.TempDir(), "ca.pem")
		certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
		require.NoError(t, os.WriteFile(caFile, certPEM, 0o600))
		return srv.URL, caFile, &newConns
	default:
		srv.Start()
		return srv.URL, "", &newConns
	}
}

func TestRequestsReuseConnections(t *testing.T) {
	for _, scheme := range []string{"unix", "http", "https"} {
		t.Run(scheme, func(t *testing.T) {
			url, caFile, newConns := startCountingServer(t, scheme)

			httpClient, err := NewHTTPClientWithOpts(url, "", caFile, "", 5, nil)
			require.NoError(t, err)
			gitlabClient, err := NewGitlabNetClient("", "", "secret", httpClient)
			require.NoError(t, err)

			for range reuseRounds {
				var wg sync.WaitGroup
				for range reuseConcurrency {
					wg.Add(1)
					go func() {
						defer wg.Done()
						response, err := gitlabClient.Get(context.Background(), "/check")
						if err != nil {
							t.Errorf("request failed: %v", err)
							return
						}
						_, _ = io.Copy(io.Discard, response.Body)
						_ = response.Body.Close()
					}()
				}
				wg.Wait()
			}

			// Without reuse this is one connection per request (200).
			require.LessOrEqual(t, newConns.Load(), int64(2*reuseConcurrency))
		})
	}
}
