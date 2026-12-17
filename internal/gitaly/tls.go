package gitaly

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"os"

	"google.golang.org/grpc"

	gitalyclient "gitlab.com/gitlab-org/gitaly/v19/client"
)

// Config contains the gitaly: block of config.yml.
type Config struct {
	CertFile   string `yaml:"cert_file"`
	KeyFile    string `yaml:"key_file"`
	CAFile     string `yaml:"ca_file"`
	ServerName string `yaml:"server_name"`
}

// Configure loads the client certificate named by cfg once and keeps it for every later dial.
func (c *Client) Configure(cfg Config) error {
	cert, err := loadClientCertificate(cfg)
	if err != nil {
		return err
	}

	c.clientCertificate = cert

	return nil
}

func (c *Client) dialSidechannel(ctx context.Context, address string, connOpts []gitalyclient.DialOption) (*grpc.ClientConn, error) {
	return gitalyclient.DialSidechannel(ctx, address, c.SidechannelRegistry, append(connOpts, clientCertificateOptions(c.clientCertificate)...)...)
}

func clientCertificateOptions(cert *tls.Certificate) []gitalyclient.DialOption {
	if cert == nil {
		return nil
	}

	return []gitalyclient.DialOption{gitalyclient.WithClientCertificate(*cert)}
}

func loadClientCertificate(c Config) (*tls.Certificate, error) {
	if c.CAFile != "" {
		return nil, errors.New("gitaly.ca_file is not supported: Gitaly servers are verified against the system roots")
	}

	if c.ServerName != "" {
		return nil, errors.New("gitaly.server_name is not supported")
	}

	if c.CertFile == "" && c.KeyFile == "" {
		return nil, nil
	}

	if c.CertFile == "" {
		return nil, errors.New("gitaly.cert_file is required when gitaly.key_file is set")
	}

	if c.KeyFile == "" {
		return nil, errors.New("gitaly.key_file is required when gitaly.cert_file is set")
	}

	certPEM, err := os.ReadFile(c.CertFile)
	if err != nil {
		return nil, fmt.Errorf("gitaly.cert_file: %w", err)
	}

	keyPEM, err := os.ReadFile(c.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("gitaly.key_file: %w", err)
	}

	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("gitaly.cert_file and gitaly.key_file: %w", err)
	}

	return &cert, nil
}
