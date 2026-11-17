package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTCPDialerAddressFailover(t *testing.T) {
	firstAddress, secondAddress := "10.0.0.1:8181", "10.0.0.2:8181"
	for _, tc := range []struct {
		name          string
		firstError    error
		secondError   error
		cancelAfter   time.Duration
		wantAddresses []string
		wantElapsed   time.Duration
		wantError     error
	}{
		{
			name: "stalled address falls through to a healthy address", firstError: context.DeadlineExceeded,
			wantAddresses: []string{firstAddress, secondAddress}, wantElapsed: DialTimeout,
		},
		{
			name: "every address stalls", firstError: context.DeadlineExceeded, secondError: context.DeadlineExceeded,
			wantAddresses: []string{firstAddress, secondAddress}, wantElapsed: 2 * DialTimeout,
			wantError: context.DeadlineExceeded,
		},
		{
			name: "refused address falls through immediately", firstError: syscall.ECONNREFUSED,
			wantAddresses: []string{firstAddress, secondAddress},
		},
		{
			name: "parent cancellation stops failover", firstError: context.DeadlineExceeded,
			secondError: context.DeadlineExceeded, cancelAfter: 500 * time.Millisecond,
			wantAddresses: []string{firstAddress}, wantElapsed: 500 * time.Millisecond, wantError: context.Canceled,
		},
		{
			name: "first healthy address wins", wantAddresses: []string{firstAddress},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if tc.cancelAfter > 0 {
					timer := time.AfterFunc(tc.cancelAfter, cancel)
					defer timer.Stop()
				}
				conn, peer := net.Pipe()
				defer conn.Close()
				defer peer.Close()
				var attempts []string
				lookupCalls := 0
				dialer := tcpDialer{
					lookupIPAddr: func(ctx context.Context, host string) ([]net.IPAddr, error) {
						lookupCalls++
						assert.Equal(t, "gitlab", host)
						return fakeLookup("10.0.0.1", "10.0.0.2")(ctx, host)
					},
					dial: fakeDial(t, &attempts, conn, map[string]error{firstAddress: tc.firstError, secondAddress: tc.secondError}),
				}
				start := time.Now()

				got, err := dialer.DialContext(ctx, "tcp", "gitlab:8181")

				if tc.wantError == nil {
					require.NoError(t, err)
					assert.Same(t, conn, got)
				} else {
					require.ErrorIs(t, err, tc.wantError)
					require.ErrorContains(t, err, firstAddress)
					assert.Nil(t, got)
				}
				assert.Equal(t, tc.wantElapsed, time.Since(start))
				assert.Equal(t, 1, lookupCalls)
				assert.Equal(t, tc.wantAddresses, attempts)
			})
		})
	}
}

func TestTCPDialerSlowLookup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		defer conn.Close()
		defer peer.Close()
		start := time.Now()
		dialer := tcpDialer{
			lookupIPAddr: func(ctx context.Context, host string) ([]net.IPAddr, error) {
				_, hasDeadline := ctx.Deadline()
				assert.False(t, hasDeadline)
				time.Sleep(5 * time.Second)
				return fakeLookup("10.0.0.1")(ctx, host)
			},
			dial: func(ctx context.Context, _, address string) (net.Conn, error) {
				deadline, ok := ctx.Deadline()
				assert.True(t, ok)
				assert.Equal(t, start.Add(5*time.Second+DialTimeout), deadline)
				assert.Equal(t, "10.0.0.1:8181", address)
				return conn, nil
			},
		}

		got, err := dialer.DialContext(context.Background(), "tcp", "gitlab:8181")

		require.NoError(t, err)
		assert.Same(t, conn, got)
		assert.Equal(t, 5*time.Second, time.Since(start))
	})
}

func TestTCPDialerErrorsBeforeConnect(t *testing.T) {
	lookupError := &net.DNSError{Err: "no such host", Name: "gitlab.invalid", IsNotFound: true}
	address := "gitlab.invalid:8181"
	for _, tc := range []struct {
		name         string
		address      string
		lookupError  error
		canceled     bool
		wantLookups  int
		wantError    string
		wantErrIs    error
		wantNotFound bool
	}{
		{
			name: "lookup error", address: address, lookupError: lookupError, wantLookups: 1,
			wantError: "dial tcp: lookup gitlab.invalid: no such host", wantErrIs: lookupError,
		},
		{
			name: "empty address list", address: address, wantLookups: 1,
			wantError: "dial tcp: lookup gitlab.invalid: no such host", wantNotFound: true,
		},
		{
			name: "bad address", address: "no-port",
			wantError: "dial tcp: address no-port: missing port in address",
		},
		{
			name: "canceled before dialing", address: address, canceled: true, wantLookups: 1,
			wantError: "dial tcp: context canceled", wantErrIs: context.Canceled,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			lookups := 0
			dialer := tcpDialer{
				lookupIPAddr: func(ctx context.Context, host string) ([]net.IPAddr, error) {
					lookups++
					if tc.canceled {
						return fakeLookup("10.0.0.1")(ctx, host)
					}
					return nil, tc.lookupError
				},
				dial: func(context.Context, string, string) (net.Conn, error) {
					t.Fatal("unexpected dial")
					return nil, nil
				},
			}

			conn, err := dialer.DialContext(ctx, "tcp", tc.address)

			require.EqualError(t, err, tc.wantError)
			assert.Nil(t, conn)
			assert.Equal(t, tc.wantLookups, lookups)
			var opError *net.OpError
			require.ErrorAs(t, err, &opError)
			assert.Equal(t, "dial", opError.Op)
			assert.Equal(t, "tcp", opError.Net)
			if tc.wantErrIs != nil {
				require.ErrorIs(t, err, tc.wantErrIs)
			}
			if tc.wantNotFound {
				var dnsError *net.DNSError
				require.ErrorAs(t, err, &dnsError)
				assert.True(t, dnsError.IsNotFound)
			}
		})
	}
}

func TestTCPDialerAddressFormatting(t *testing.T) {
	var addresses []string
	dialer := tcpDialer{
		lookupIPAddr: func(context.Context, string) ([]net.IPAddr, error) {
			return []net.IPAddr{
				{IP: net.ParseIP("10.0.0.1")},
				{IP: net.ParseIP("fe80::1"), Zone: "eth0"},
			}, nil
		},
		dial: func(_ context.Context, _, address string) (net.Conn, error) {
			addresses = append(addresses, address)
			return nil, fmt.Errorf("%s: %w", address, syscall.ECONNREFUSED)
		},
	}

	_, err := dialer.DialContext(context.Background(), "tcp", "gitlab:8181")

	require.ErrorIs(t, err, syscall.ECONNREFUSED)
	require.ErrorContains(t, err, "10.0.0.1:8181")
	assert.Equal(t, []string{"10.0.0.1:8181", "[fe80::1%eth0]:8181"}, addresses)
}

func TestDialContext(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)

	conn, err := DialContext(context.Background(), "tcp", net.JoinHostPort("localhost", port))

	require.NoError(t, err)
	require.NotNil(t, conn)
	conn.Close()
}

func TestDialContextUsesCurrentDefaultResolver(t *testing.T) {
	originalResolver := net.DefaultResolver
	t.Cleanup(func() { net.DefaultResolver = originalResolver })
	lookupError := errors.New("replacement default resolver")
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(context.Context, string, string) (net.Conn, error) {
			return nil, lookupError
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	_, err := DialContext(ctx, "tcp", "gitlab.invalid.:8181")

	require.ErrorContains(t, err, lookupError.Error())
}

func fakeLookup(addresses ...string) func(context.Context, string) ([]net.IPAddr, error) {
	return func(context.Context, string) ([]net.IPAddr, error) {
		var result []net.IPAddr
		for _, address := range addresses {
			result = append(result, net.IPAddr{IP: net.ParseIP(address)})
		}
		return result, nil
	}
}

func fakeDial(t *testing.T, attempts *[]string, conn net.Conn, addressErrors map[string]error) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		assert.Equal(t, "tcp", network)
		*attempts = append(*attempts, address)
		err := addressErrors[address]
		if err == nil {
			return conn, nil
		}
		if err == context.DeadlineExceeded {
			<-ctx.Done()
			err = ctx.Err()
		}
		return nil, fmt.Errorf("%s: %w", address, err)
	}
}
