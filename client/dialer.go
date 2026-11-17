package client

import (
	"context"
	"net"
)

type tcpDialer struct {
	lookupIPAddr func(context.Context, string) ([]net.IPAddr, error)
	dial         func(context.Context, string, string) (net.Conn, error)
}

var defaultTCPDialer = tcpDialer{
	lookupIPAddr: func(ctx context.Context, host string) ([]net.IPAddr, error) {
		return net.DefaultResolver.LookupIPAddr(ctx, host)
	},
	dial: (&net.Dialer{}).DialContext,
}

// DialContext connects to host:port, resolving once and dialing each address in
// resolver order with its own DialTimeout. DNS keeps resolver timeouts for
// nameserver failover. IPv4/IPv6 are not raced with Happy Eyeballs, so a
// blackholed path can delay the next by DialTimeout.
func DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return defaultTCPDialer.DialContext(ctx, network, address)
}

func (d tcpDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, dialOpError(network, err)
	}

	addresses, err := d.lookupIPAddr(ctx, host)
	if err != nil {
		return nil, dialOpError(network, err)
	}

	var firstError error
	for _, addr := range addresses {
		if ctx.Err() != nil {
			break
		}
		conn, dialError := d.dialAddr(ctx, network, net.JoinHostPort(addr.String(), port))
		if dialError == nil {
			return conn, nil
		}
		if firstError == nil {
			firstError = dialError
		}
	}
	if firstError != nil {
		return nil, firstError
	}
	if err := ctx.Err(); err != nil {
		return nil, dialOpError(network, err)
	}
	return nil, dialOpError(network, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true})
}

func (d tcpDialer) dialAddr(ctx context.Context, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, DialTimeout)
	defer cancel()
	return d.dial(ctx, network, address)
}

func dialOpError(network string, err error) *net.OpError {
	return &net.OpError{Op: "dial", Net: network, Err: err}
}
