//go:build fips140v1.0

package sshd

import (
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"
)

// TestMLDSAUnavailableInFIPS140v1 checks that a build with the certified Go
// Cryptographic Module (GOFIPS140=v1.0.0), as Omnibus and CNG ship, leaves out
// ML-DSA. x/crypto excludes it with the fips140v1.0 build tag.
func TestMLDSAUnavailableInFIPS140v1(t *testing.T) {
	algorithms := ssh.SupportedAlgorithms()
	require.NotContains(t, algorithms.PublicKeyAuths, ssh.KeyAlgoMLDSA44Ed25519)
	require.NotContains(t, algorithms.HostKeys, ssh.KeyAlgoMLDSA44Ed25519)
}
