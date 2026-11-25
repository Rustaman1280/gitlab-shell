package gitlab_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/clients/gitlab"
)

func startCountingServer(t *testing.T, unix bool) (string, *atomic.Int64) {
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

	if !unix {
		srv.Start()
		return srv.URL, &newConns
	}

	socket := filepath.Join(t.TempDir(), "gitlab.sock")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	srv.Listener = listener
	srv.Start()
	return "http+unix://" + socket, &newConns
}

func TestRequestsReuseConnections(t *testing.T) {
	const rounds, concurrency = 10, 20

	for _, unix := range []bool{true, false} {
		t.Run(fmt.Sprintf("unix=%t", unix), func(t *testing.T) {
			url, newConns := startCountingServer(t, unix)
			c, err := gitlab.New(&gitlab.Config{GitlabURL: url, Secret: testSecret, ReadTimeoutSeconds: 5})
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
