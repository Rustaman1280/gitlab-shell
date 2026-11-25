package git

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// Geo git-over-HTTP (also used for Cells SSH-over-HTTP) opens a connection
// per request, and per redirect hop.
func TestRequestsDoNotReuseConnections(t *testing.T) {
	var newConns atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == infoRefsPath {
			http.Redirect(w, r, "/redirected"+infoRefsPath, http.StatusFound)
			return
		}
		_, _ = w.Write([]byte("ok"))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	client := &Client{URL: srv.URL}
	const requests = 5
	for range requests {
		response, err := client.InfoRefs(context.Background(), "git-upload-pack")
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, response.Body)
		require.NoError(t, response.Body.Close())

		response, err = client.UploadPack(context.Background(), http.NoBody)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, response.Body)
		require.NoError(t, response.Body.Close())
	}

	// Per round: two connections for the redirected GET, one for the POST.
	require.Equal(t, int64(requests*3), newConns.Load())
}
