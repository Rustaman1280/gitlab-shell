package gitlab

import (
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gitlab.com/gitlab-org/gitlab-shell/v14/client"
)

func TestBuildTransport_Timeouts(t *testing.T) {
	cases := []struct {
		name             string
		url              string
		wantSharedDialer bool
	}{
		{"http", "http://localhost", true},
		{"https", "https://localhost", true},
		{"unix", "http+unix:///tmp/x.sock", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			roundTripper, _, err := buildTransport(&Config{GitlabURL: tc.url})
			require.NoError(t, err)
			transport, ok := roundTripper.(*http.Transport)
			require.True(t, ok)
			if tc.wantSharedDialer {
				assert.Equal(t, reflect.ValueOf(client.DialContext).Pointer(), reflect.ValueOf(transport.DialContext).Pointer())
			} else {
				assert.NotNil(t, transport.DialContext)
			}
			assert.Equal(t, client.TLSHandshakeTimeout, transport.TLSHandshakeTimeout)
		})
	}
}

func TestHTTPClientRoutedHTTPSUsesHTTP2(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()

	cfg := &Config{GitlabURL: "http://localhost:3000", Secret: "test-secret"}
	roundTripper, _, err := buildTransport(cfg)
	require.NoError(t, err)
	transport := roundTripper.(*http.Transport)
	transport.TLSClientConfig = server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	defer transport.CloseIdleConnections()

	client, err := New(cfg)
	require.NoError(t, err)
	client.inner.HTTPClient().Transport = transport

	response, err := client.WithHost(server.URL).Get(t.Context(), "/check")
	require.NoError(t, err)
	defer response.Body.Close()

	assert.Equal(t, 2, response.ProtoMajor)
	assert.Equal(t, "h2", response.TLS.NegotiatedProtocol)
}

func TestNew_ReadTimeout(t *testing.T) {
	cases := []struct {
		name               string
		readTimeoutSeconds uint64
		wantTimeout        time.Duration
	}{
		{"default", 0, 300 * time.Second},
		{"configured", 10, 10 * time.Second},
		{"overflow", math.MaxUint64, 300 * time.Second},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(&Config{
				GitlabURL:          "http://localhost",
				Secret:             "test-secret",
				ReadTimeoutSeconds: tc.readTimeoutSeconds,
			})
			require.NoError(t, err)
			require.Equal(t, tc.wantTimeout, c.inner.HTTPClient().Timeout)
		})
	}
}

func TestLoggableURL_StripsQueryFragmentAndUserinfo(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "http://user:pass@localhost:8080/api/v4/internal/discover?username=alice&key=abc#frag", nil)
	require.NoError(t, err)

	require.Equal(t, "http://localhost:8080/api/v4/internal/discover", loggableURL(req))
}
