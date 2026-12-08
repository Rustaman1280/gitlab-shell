package sshd

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/testhelper"
)

const (
	errCertExpired             = "ssh: cert has expired"
	errCertNotYetValid         = "ssh: cert is not yet valid"
	errCertBadSignature        = "ssh: certificate signature does not verify"
	forceCommandOption         = "force-command"
	errUnsupportedForceCommand = `ssh: unsupported critical option "force-command" in certificate`
	otherPrincipal             = "other"
)

// upstreamCertCodeHash is the SHA-256 of x/crypto's CertChecker.Authenticate,
// CertChecker.CheckCert and Certificate.bytesForSigning, printed without
// comments. handleUserCertificate does the checks in Authenticate, and checkCert
// and certBytesForSigning are based on the other two.
const upstreamCertCodeHash = "9620e74eb4fe5c1aaec7185842a7996960d4e4eccf3fe61f69f3f9f15b882461"

// TestCheckCertTracksUpstream fails when an x/crypto bump changes the upstream
// code that handleUserCertificate and checkCert follow, so a reviewer can carry
// over any fix.
func TestCheckCertTracksUpstream(t *testing.T) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "golang.org/x/crypto").Output()
	require.NoError(t, err)
	dir := strings.TrimSpace(string(out))
	require.NotEmpty(t, dir, "x/crypto source not found, run go mod download")

	fset := token.NewFileSet()
	// Without parser.ParseComments, most comment-only changes don't change the hash.
	file, err := parser.ParseFile(fset, filepath.Join(dir, "ssh", "certs.go"), nil, 0)
	require.NoError(t, err)

	var buf bytes.Buffer
	for _, name := range []string{"Authenticate", "CheckCert", "bytesForSigning"} {
		var fn *ast.FuncDecl
		for _, decl := range file.Decls {
			if d, ok := decl.(*ast.FuncDecl); ok && d.Recv != nil && d.Name.Name == name {
				fn = d
			}
		}
		require.NotNil(t, fn, "%s not found in x/crypto ssh/certs.go", name)
		require.NoError(t, printer.Fprint(&buf, fset, fn))
	}

	sum := sha256.Sum256(buf.Bytes())
	require.Equal(t, upstreamCertCodeHash, hex.EncodeToString(sum[:]),
		"x/crypto changed Authenticate, CheckCert or bytesForSigning. Compare them "+
			"with handleUserCertificate, checkCert and certBytesForSigning in "+
			"server_config.go, carry over any fix, then update upstreamCertCodeHash.")
}

func newSigner(t *testing.T, key any) ssh.Signer {
	t.Helper()

	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)

	return signer
}

func newTestCert(t *testing.T, ca ssh.Signer, now time.Time, principals []string, modify, tamper func(*ssh.Certificate)) *ssh.Certificate {
	t.Helper()

	cert := &ssh.Certificate{
		CertType:        ssh.UserCert,
		Key:             rsaPublicKey(t),
		KeyId:           "user@example.com",
		ValidPrincipals: principals,
		ValidAfter:      uint64(now.Add(-time.Hour).Unix()),
		ValidBefore:     uint64(now.Add(time.Hour).Unix()),
	}
	if modify != nil {
		modify(cert)
	}
	testhelper.SignCert(t, cert, ca)
	if tamper != nil {
		tamper(cert)
	}

	return cert
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// TestCheckCertMatchesUpstream checks that checkCert treats a certificate with
// no principals the way upstream CheckCert treats the same certificate with the
// user as its principal.
func TestCheckCertMatchesUpstream(t *testing.T) {
	now := time.Now()
	nowUnix := uint64(now.Unix())

	rsaCA, _ := createCAKeyPair(t)
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	edCA := newSigner(t, edKey)
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	ecCA := newSigner(t, ecKey)
	_, otherKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	otherCA := newSigner(t, otherKey)

	testCases := []struct {
		desc        string
		ca          ssh.Signer
		modify      func(*ssh.Certificate)
		tamper      func(*ssh.Certificate)
		expectedErr string
	}{
		{
			desc: "valid, RSA CA",
			ca:   rsaCA,
		}, {
			desc: "valid, Ed25519 CA",
			ca:   edCA,
		}, {
			desc: "valid, ECDSA CA",
			ca:   ecCA,
		}, {
			desc:   "host certificate type is not checked here",
			ca:     edCA,
			modify: func(c *ssh.Certificate) { c.CertType = ssh.HostCert },
		}, {
			desc:   "no expiry",
			ca:     edCA,
			modify: func(c *ssh.Certificate) { c.ValidBefore = ssh.CertTimeInfinity },
		}, {
			desc:   "valid from now",
			ca:     edCA,
			modify: func(c *ssh.Certificate) { c.ValidAfter = nowUnix },
		}, {
			desc:        "expires now",
			ca:          edCA,
			modify:      func(c *ssh.Certificate) { c.ValidBefore = nowUnix },
			expectedErr: errCertExpired,
		}, {
			desc:        "not yet valid",
			ca:          edCA,
			modify:      func(c *ssh.Certificate) { c.ValidAfter = nowUnix + 60 },
			expectedErr: errCertNotYetValid,
		}, {
			desc:        "expired",
			ca:          edCA,
			modify:      func(c *ssh.Certificate) { c.ValidBefore = nowUnix - 60 },
			expectedErr: errCertExpired,
		}, {
			desc:        "valid after is past MaxInt64",
			ca:          edCA,
			modify:      func(c *ssh.Certificate) { c.ValidAfter = 1 << 63 },
			expectedErr: errCertNotYetValid,
		}, {
			desc:        "valid before is past MaxInt64",
			ca:          edCA,
			modify:      func(c *ssh.Certificate) { c.ValidBefore = 1 << 63 },
			expectedErr: errCertExpired,
		}, {
			desc:   "source-address critical option",
			ca:     edCA,
			modify: func(c *ssh.Certificate) { c.CriticalOptions = map[string]string{sourceAddressExt: "127.0.0.1/32"} },
		}, {
			desc:   "extensions are not checked",
			ca:     edCA,
			modify: func(c *ssh.Certificate) { c.Extensions = map[string]string{"permit-pty": ""} },
		}, {
			desc:        "unsupported critical option",
			ca:          edCA,
			modify:      func(c *ssh.Certificate) { c.CriticalOptions = map[string]string{forceCommandOption: "id"} },
			expectedErr: errUnsupportedForceCommand,
		}, {
			desc: "unsupported critical option is reported before expiry",
			ca:   edCA,
			modify: func(c *ssh.Certificate) {
				c.CriticalOptions = map[string]string{forceCommandOption: "id"}
				c.ValidBefore = nowUnix - 60
			},
			expectedErr: errUnsupportedForceCommand,
		}, {
			desc:        "key ID changed after signing",
			ca:          rsaCA,
			tamper:      func(c *ssh.Certificate) { c.KeyId = "admin@example.com" },
			expectedErr: errCertBadSignature,
		}, {
			desc:        "expiry extended after signing",
			ca:          edCA,
			tamper:      func(c *ssh.Certificate) { c.ValidBefore = ssh.CertTimeInfinity },
			expectedErr: errCertBadSignature,
		}, {
			desc:        "signature key swapped after signing",
			ca:          edCA,
			tamper:      func(c *ssh.Certificate) { c.SignatureKey = otherCA.PublicKey() },
			expectedErr: errCertBadSignature,
		},
	}

	checker := &ssh.CertChecker{
		SupportedCriticalOptions: supportedCriticalOptions,
		Clock:                    func() time.Time { return now },
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			withoutPrincipals := newTestCert(t, tc.ca, now, nil, tc.modify, tc.tamper)
			withPrincipals := newTestCert(t, tc.ca, now, []string{testUser}, tc.modify, tc.tamper)

			ourErr := checkCert(testUser, withoutPrincipals, now)
			upstreamErr := checker.CheckCert(testUser, withPrincipals)

			require.Equal(t, errString(upstreamErr), errString(ourErr))
			require.Equal(t, tc.expectedErr, errString(ourErr))
		})
	}
}

// TestCertBytesForSigningMatchesUpstream verifies certificates signed by
// upstream SignCert against certBytesForSigning. testhelper.SignCert uses the
// same hand-copied bytes for certificates without principals, so without this
// a mistake in the copy would pass every other test.
func TestCertBytesForSigningMatchesUpstream(t *testing.T) {
	rsaCA, _ := createCAKeyPair(t)
	ecdsaKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	_, ed25519Key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	for desc, ca := range map[string]ssh.Signer{
		"rsa":     rsaCA,
		"ecdsa":   newSigner(t, ecdsaKey),
		"ed25519": newSigner(t, ed25519Key),
	} {
		t.Run(desc, func(t *testing.T) {
			cert := newTestCert(t, ca, time.Now(), []string{user}, func(c *ssh.Certificate) {
				c.Serial = 42
				c.CriticalOptions = map[string]string{"source-address": "127.0.0.1/32"}
				c.Extensions = map[string]string{"permit-pty": ""}
			}, nil)

			require.NoError(t, cert.SignatureKey.Verify(certBytesForSigning(cert), cert.Signature))
		})
	}
}

func TestCheckCertWithPrincipals(t *testing.T) {
	now := time.Now()
	ca, _ := createCAKeyPair(t)

	testCases := []struct {
		desc        string
		principals  []string
		tamper      func(*ssh.Certificate)
		expectedErr string
	}{
		{
			desc:       "principals include user",
			principals: []string{otherPrincipal, testUser},
		}, {
			desc:        "principals exclude user",
			principals:  []string{otherPrincipal},
			expectedErr: `ssh: principal "user" not in the set of valid principals for given certificate: ["other"]`,
		}, {
			desc:        "user added to principals after signing",
			principals:  []string{otherPrincipal},
			tamper:      func(c *ssh.Certificate) { c.ValidPrincipals = []string{testUser} },
			expectedErr: errCertBadSignature,
		}, {
			desc:        "principals removed after signing",
			principals:  []string{otherPrincipal},
			tamper:      func(c *ssh.Certificate) { c.ValidPrincipals = nil },
			expectedErr: errCertBadSignature,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			cert := newTestCert(t, ca, now, tc.principals, nil, tc.tamper)
			require.Equal(t, tc.expectedErr, errString(checkCert(testUser, cert, now)))
		})
	}
}
