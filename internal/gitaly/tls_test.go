package gitaly

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	keyCanary  = "canary-key-material"
	tcpAddress = "tcp://localhost:9999"
)

func writePair(t *testing.T, dir, name string) (certPath, keyPath string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	certPath = filepath.Join(dir, name+".crt")
	keyPath = filepath.Join(dir, name+".key")

	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))

	return certPath, keyPath
}

func TestConfigure(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writePair(t, dir, "good")
	otherCertPath, otherKeyPath := writePair(t, dir, "other")

	notPEM := filepath.Join(dir, "not-pem")
	require.NoError(t, os.WriteFile(notPEM, []byte(keyCanary), 0o600))

	unreadable := filepath.Join(dir, "unreadable.key")
	require.NoError(t, os.WriteFile(unreadable, []byte(keyCanary), 0o000))

	missing := filepath.Join(dir, "missing")

	testCases := []struct {
		desc       string
		cfg        Config
		wantErr    string
		skipAsRoot bool
	}{
		{desc: "unset", cfg: Config{}},
		{desc: "valid pair", cfg: Config{CertFile: certPath, KeyFile: keyPath}},
		{desc: "cert_file only", cfg: Config{CertFile: certPath}, wantErr: "gitaly.key_file is required"},
		{desc: "key_file only", cfg: Config{KeyFile: keyPath}, wantErr: "gitaly.cert_file is required"},
		{desc: "missing cert_file", cfg: Config{CertFile: missing, KeyFile: keyPath}, wantErr: "gitaly.cert_file: open"},
		{desc: "missing key_file", cfg: Config{CertFile: certPath, KeyFile: missing}, wantErr: "gitaly.key_file: open"},
		{desc: "unreadable key_file", cfg: Config{CertFile: certPath, KeyFile: unreadable}, wantErr: "gitaly.key_file: open", skipAsRoot: true},
		{desc: "not PEM", cfg: Config{CertFile: notPEM, KeyFile: notPEM}, wantErr: "gitaly.cert_file and gitaly.key_file"},
		{desc: "mismatched pair", cfg: Config{CertFile: certPath, KeyFile: otherKeyPath}, wantErr: "gitaly.cert_file and gitaly.key_file"},
		{desc: "directory", cfg: Config{CertFile: dir, KeyFile: keyPath}, wantErr: "gitaly.cert_file"},
		{desc: "rejects ca_file", cfg: Config{CertFile: otherCertPath, KeyFile: otherKeyPath, CAFile: certPath}, wantErr: "gitaly.ca_file"},
		{desc: "rejects server_name", cfg: Config{ServerName: "gitaly.internal"}, wantErr: "gitaly.server_name"},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			if tc.skipAsRoot && os.Geteuid() == 0 {
				t.Skip("root reads mode 000 files")
			}

			err := (&Client{}).Configure(tc.cfg)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}

			require.ErrorContains(t, err, tc.wantErr)
			require.NotContains(t, err.Error(), keyCanary)
			require.NotContains(t, err.Error(), "BEGIN")
		})
	}
}

func TestClientCertificateOptionsSet(t *testing.T) {
	cert := tls.Certificate{}
	require.Len(t, clientCertificateOptions(&cert), 1)
}

func TestClientCertificateOptionsUnsetMatchesDefault(t *testing.T) {
	require.Empty(t, clientCertificateOptions(nil))
}

func TestNewConnectionDoesNotRereadFiles(t *testing.T) {
	certPath, keyPath := writePair(t, t.TempDir(), "good")

	c := newClient()
	require.NoError(t, c.Configure(Config{CertFile: certPath, KeyFile: keyPath}))
	require.NotNil(t, c.clientCertificate)

	require.NoError(t, os.Remove(certPath))
	require.NoError(t, os.Remove(keyPath))

	_, err := c.GetConnection(context.Background(), Command{CacheKey: CacheKey{ServiceName: uploadPackCmd, Address: tcpAddress}})
	require.NoError(t, err)
}

func startMutualTLSListener(t *testing.T, serverCert, serverKey string) (address string, peers <-chan string) {
	t.Helper()

	pair, err := tls.LoadX509KeyPair(serverCert, serverKey)
	require.NoError(t, err)

	lis, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{pair},
		ClientAuth:   tls.RequireAnyClientCert,
		MinVersion:   tls.VersionTLS12,
	})
	require.NoError(t, err)

	seen := make(chan string, 8)

	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}

			go func() {
				defer conn.Close()

				tlsConn := conn.(*tls.Conn)
				if err := tlsConn.Handshake(); err != nil {
					return
				}

				if certs := tlsConn.ConnectionState().PeerCertificates; len(certs) > 0 {
					seen <- certs[0].Subject.CommonName
				}
			}()
		}
	}()

	t.Cleanup(func() { _ = lis.Close() })

	return "tls://" + lis.Addr().String(), seen
}

func writeServerPair(t *testing.T, dir string) (certPath, keyPath string) {
	t.Helper()

	certPath, keyPath, err := generateServerPair(dir)
	require.NoError(t, err)

	return certPath, keyPath
}

func generateServerPair(dir string) (certPath, keyPath string, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return "", "", err
	}

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "gitaly"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return "", "", err
	}

	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return "", "", err
	}

	certPath = filepath.Join(dir, "server.crt")
	keyPath = filepath.Join(dir, "server.key")

	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		return "", "", err
	}

	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		return "", "", err
	}

	return certPath, keyPath, nil
}

var trustedServerCert, trustedServerKey string

// Go reads the system roots once per process, so the server certificate the
// client trusts is created and exported before any test can dial.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "gitaly-tls")
	if err != nil {
		panic(err)
	}

	trustedServerCert, trustedServerKey, err = generateServerPair(dir)
	if err != nil {
		panic(err)
	}

	_ = os.Setenv("SSL_CERT_FILE", trustedServerCert)
	_ = os.Setenv("SSL_CERT_DIR", dir)

	code := m.Run()

	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func TestHandshakeWithServerRequiringCertificate(t *testing.T) {
	dial := func(t *testing.T, c *Client, address string) {
		t.Helper()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		conn, err := c.GetConnection(ctx, Command{CacheKey: CacheKey{ServiceName: uploadPackCmd, Address: address}})
		require.NoError(t, err)

		_, _ = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		require.NoError(t, conn.Close())
	}

	t.Run("certificate configured", func(t *testing.T) {
		address, peers := startMutualTLSListener(t, trustedServerCert, trustedServerKey)
		certPath, keyPath := writePair(t, t.TempDir(), "shell")

		c := newClient()
		require.NoError(t, c.Configure(Config{CertFile: certPath, KeyFile: keyPath}))

		dial(t, c, address)

		select {
		case cn := <-peers:
			require.Equal(t, "shell", cn)
		case <-time.After(5 * time.Second):
			t.Fatal("server never saw a client certificate")
		}
	})

	t.Run("server certificate not trusted", func(t *testing.T) {
		untrustedCert, untrustedKey := writeServerPair(t, t.TempDir())
		address, peers := startMutualTLSListener(t, untrustedCert, untrustedKey)
		certPath, keyPath := writePair(t, t.TempDir(), "shell")

		c := newClient()
		require.NoError(t, c.Configure(Config{CertFile: certPath, KeyFile: keyPath}))

		dial(t, c, address)

		require.Empty(t, peers)
	})

	t.Run("certificate not configured", func(t *testing.T) {
		address, peers := startMutualTLSListener(t, trustedServerCert, trustedServerKey)

		dial(t, newClient(), address)

		require.Empty(t, peers)
	})
}

func TestPlaintextAddressSendsNoTLS(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lis.Close() })

	first := make(chan byte, 1)

	go func() {
		conn, acceptErr := lis.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()

		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))

		b := make([]byte, 1)
		if _, readErr := conn.Read(b); readErr == nil {
			first <- b[0]
		}
	}()

	certPath, keyPath := writePair(t, t.TempDir(), "shell")

	c := newClient()
	require.NoError(t, c.Configure(Config{CertFile: certPath, KeyFile: keyPath}))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := c.GetConnection(ctx, Command{CacheKey: CacheKey{ServiceName: uploadPackCmd, Address: "tcp://" + lis.Addr().String()}})
	require.NoError(t, err)

	_, _ = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})

	select {
	case b := <-first:
		require.NotEqual(t, byte(0x16), b, "a TLS handshake record reached a tcp:// address")
	case <-time.After(5 * time.Second):
		t.Fatal("no bytes reached the plaintext listener")
	}
}
