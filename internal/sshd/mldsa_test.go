//go:build go1.27 && !fips140v1.0

package sshd

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/http"
	"os"
	"path"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/ssh"

	"gitlab.com/gitlab-org/gitlab-shell/v14/client/testserver"
	"gitlab.com/gitlab-org/gitlab-shell/v14/internal/config"
)

func newMLDSASigner(t *testing.T) (ssh.Signer, *pem.Block) {
	t.Helper()

	key, err := ssh.GenerateCompositeKey(ssh.KeyAlgoMLDSA44Ed25519)
	require.NoError(t, err)
	signer, err := ssh.NewSignerFromKey(key)
	require.NoError(t, err)
	block, err := ssh.MarshalPrivateKey(key, "")
	require.NoError(t, err)

	return signer, block
}

// TestMLDSAKeys checks that gitlab-sshd accepts an ssh-mldsa44-ed25519 host key
// and user key, the key type OpenSSH 10.6 generates. Omnibus and the Helm chart
// leave public_key_algorithms empty, so x/crypto's defaults must include it.
func TestMLDSAKeys(t *testing.T) {
	hostSigner, hostBlock := newMLDSASigner(t)
	hostKeyFile := path.Join(t.TempDir(), "host.key")
	require.NoError(t, os.WriteFile(hostKeyFile, pem.EncodeToMemory(hostBlock), 0o600))

	userSigner, _ := newMLDSASigner(t)
	userKey := base64.RawStdEncoding.EncodeToString(userSigner.PublicKey().Marshal())

	url := testserver.StartSocketHTTPServer(t, []testserver.TestRequestHandler{
		{
			Path: authorizedKeysAPIPath,
			Handler: func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("key") != userKey {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				fmt.Fprint(w, `{"id": 1000, "key": "key"}`)
			},
		},
	})

	for _, tc := range []struct {
		desc       string
		algorithms []string
	}{
		{desc: "default public key algorithms"},
		{desc: "configured public key algorithms", algorithms: []string{ssh.KeyAlgoMLDSA44Ed25519}},
	} {
		t.Run(tc.desc, func(t *testing.T) {
			cfg := &config.Config{
				GitlabURL: url,
				RootDir:   testRootDir,
				User:      user,
				Server: config.ServerConfig{
					Listen:                  testListenAddr,
					ConcurrentSessionsLimit: 1,
					HostKeyFiles:            []string{hostKeyFile},
					PublicKeyAlgorithms:     tc.algorithms,
				},
			}

			s, err := NewServer(cfg)
			require.NoError(t, err)
			go func() { s.ListenAndServe(context.Background()) }()
			t.Cleanup(func() { s.Shutdown() })
			verifyStatus(t, s, StatusReady)

			client, err := ssh.Dial("tcp", s.Addr(), &ssh.ClientConfig{
				User:              user,
				Auth:              []ssh.AuthMethod{ssh.PublicKeys(userSigner)},
				HostKeyAlgorithms: []string{ssh.KeyAlgoMLDSA44Ed25519},
				HostKeyCallback:   ssh.FixedHostKey(hostSigner.PublicKey()),
			})
			require.NoError(t, err)
			require.NoError(t, client.Close())
		})
	}
}
