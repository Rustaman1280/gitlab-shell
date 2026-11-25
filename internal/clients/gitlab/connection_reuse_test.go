package gitlab_test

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
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/clients/gitlab"
)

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
		return "http+unix://" + socket, "", &newConns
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
	const rounds, concurrency = 10, 20

	for _, scheme := range []string{"unix", "http", "https"} {
		t.Run(scheme, func(t *testing.T) {
			url, caFile, newConns := startCountingServer(t, scheme)
			c, err := gitlab.New(&gitlab.Config{GitlabURL: url, CaFile: caFile, Secret: testSecret, ReadTimeoutSeconds: 5})
			require.NoError(t, err)

			for range rounds {
				var wg sync.WaitGroup
				for range concurrency {
					wg.Add(1)
					go func() {
						defer wg.Done()
						response, err := c.Get(context.Background(), testCheckAPIPath)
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
			require.LessOrEqual(t, newConns.Load(), int64(2*concurrency))
		})
	}
}
