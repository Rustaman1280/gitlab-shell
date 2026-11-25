// Package client provides an HTTP client with enhanced logging, tracing, and correlation handling.
package client

import (
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"gitlab.com/gitlab-org/labkit/correlation"
	"gitlab.com/gitlab-org/labkit/tracing"
	"gitlab.com/gitlab-org/labkit/v2/log"
)

type transport struct {
	next http.RoundTripper
}

// RoundTrip executes a single HTTP transaction, adding logging and tracing capabilities.
func (rt *transport) RoundTrip(request *http.Request) (*http.Response, error) {
	ctx := request.Context()

	originalRemoteIP, ok := ctx.Value(OriginalRemoteIPContextKey{}).(string)
	if ok {
		request.Header.Add("X-Forwarded-For", originalRemoteIP)
	}
	request.Header.Add("User-Agent", defaultUserAgent)

	start := time.Now()

	response, err := rt.next.RoundTrip(request)
	ctx = log.AppendFields(ctx,
		log.HTTPMethod(request.Method),
		log.HTTPURL(request.URL.String()),
		log.DurationS(time.Since(start)),
	)
	if err != nil {
		log.FromContext(ctx).ErrorContext(ctx, "Internal API unreachable", log.ErrorMessage(err.Error()))
		return response, err
	}

	ctx = log.AppendFields(ctx, log.HTTPStatusCode(response.StatusCode))

	if IsSystemErrorStatus(response.StatusCode) {
		// Redirect misroute, 400 malformed request, or 5xx: a gitlab-shell/infra failure.
		log.FromContext(ctx).ErrorContext(ctx, "Internal API error")
		return response, err
	}

	if response.StatusCode >= 400 {
		// Expected policy response (e.g. authorized_keys 404 "Key Not Found",
		// access denied). Log for visibility but keep it out of error-level
		// signals/SLOs.
		log.FromContext(ctx).InfoContext(ctx, "Internal API returned a client error")
		return response, err
	}

	if response.ContentLength >= 0 {
		ctx = log.AppendFields(ctx, slog.Int64("content_length_bytes", response.ContentLength))
	}
	log.FromContext(ctx).InfoContext(ctx, "Finished HTTP request")
	return response, nil
}

const (
	// maxIdleConnsPerHost covers a busy gitlab-sshd; net/http keeps only 2 by default.
	maxIdleConnsPerHost = 100
	// idleConnTimeout drops unused connections before NGINX does (its
	// keepalive_timeout is 65s), so a request is not sent on a connection the
	// server is closing; net/http defaults to never.
	idleConnTimeout = 55 * time.Second
)

// ConfigureConnectionPool lets t keep idle connections to the internal API for
// reuse instead of closing them or letting them pile up forever.
func ConfigureConnectionPool(t *http.Transport) *http.Transport {
	t.MaxIdleConnsPerHost = maxIdleConnsPerHost
	t.IdleConnTimeout = idleConnTimeout
	return t
}

// connectionGuard stops a retry from reusing the connection that returned a
// 5xx. Behind a layer 4 balancer (a Kubernetes Service), a pooled connection
// stays on one backend, so a retry would hit the same unhealthy pod again.
// After the failed response is closed, the next request first drops the idle
// connections, so it dials again and the balancer can pick another backend.
// This only happens on the error path; other callers redial at most once.
// It is best-effort: a concurrent request can flush the pool before the failed
// connection is back in it, and the retry backoff (at least 1s, unless the
// server sends a shorter Retry-After) normally covers that.
type connectionGuard struct {
	next              *http.Transport
	dropOnNextRequest atomic.Bool
}

// NewConnectionGuard wraps transport so that connections which returned a 5xx
// are not reused.
func NewConnectionGuard(transport *http.Transport) http.RoundTripper {
	return &connectionGuard{next: transport}
}

// RoundTrip implements http.RoundTripper.
func (g *connectionGuard) RoundTrip(request *http.Request) (*http.Response, error) {
	if g.dropOnNextRequest.Swap(false) {
		g.next.CloseIdleConnections()
	}

	response, err := g.next.RoundTrip(request)
	if err == nil && response.StatusCode >= http.StatusInternalServerError {
		response.Body = &dropIdleOnClose{ReadCloser: response.Body, guard: g}
	}

	return response, err
}

type dropIdleOnClose struct {
	io.ReadCloser
	guard *connectionGuard
}

func (b *dropIdleOnClose) Close() error {
	err := b.ReadCloser.Close()
	b.guard.dropOnNextRequest.Store(true)
	return err
}

// NewTransport creates a new transport with logging, tracing, and correlation handling.
func NewTransport(next http.RoundTripper) http.RoundTripper {
	t := &transport{next: next}
	return correlation.NewInstrumentedRoundTripper(tracing.NewRoundTripper(t))
}
