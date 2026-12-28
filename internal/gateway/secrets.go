package gateway

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"os"
)

const maxPasswordBytes = 4096

// Secret key is supplied out of band and is never persisted in the SQLite file.
func secretCipher() (cipher.AEAD, error) {
	value := os.Getenv("DB_GATEWAY_SECRET_KEY")
	if value == "" {
		return nil, nil
	}
	key, e := base64.StdEncoding.Strict().DecodeString(value)
	if e != nil || len(key) != 32 {
		return nil, errors.New("DB_GATEWAY_SECRET_KEY must be a base64-encoded 32-byte key")
	}
	block, e := aes.NewCipher(key)
	clear(key)
	if e != nil {
		return nil, errors.New("invalid gateway secret key")
	}
	return cipher.NewGCM(block)
}

func passwordAAD(id string) []byte { return []byte("db-gateway/upstream-password/v1/" + id) }

func (s *Store) sealPassword(id, password string) (string, error) {
	if s.secrets == nil {
		return "", errors.New("set DB_GATEWAY_SECRET_KEY before saving a password")
	}
	if len(password) > maxPasswordBytes {
		return "", errors.New("password exceeds length limit")
	}
	nonce := make([]byte, s.secrets.NonceSize())
	if _, e := rand.Read(nonce); e != nil {
		return "", errors.New("could not generate credential nonce")
	}
	ct := s.secrets.Seal(nonce, nonce, []byte(password), passwordAAD(id))
	return base64.StdEncoding.EncodeToString(ct), nil
}

func (s *Store) openPassword(id, encoded string) (string, error) {
	if s.secrets == nil {
		return "", errors.New("DB_GATEWAY_SECRET_KEY required for stored credentials")
	}
	ct, e := base64.StdEncoding.Strict().DecodeString(encoded)
	if e != nil || len(ct) < s.secrets.NonceSize()+s.secrets.Overhead() {
		return "", errors.New("stored credential is invalid")
	}
	n := s.secrets.NonceSize()
	plain, e := s.secrets.Open(nil, ct[:n], ct[n:], passwordAAD(id))
	if e != nil {
		return "", errors.New("stored credential authentication failed; check gateway secret key")
	}
	password := string(plain)
	clear(plain)
	return password, nil
}

// Caller holds g.mu when reading the current configuration. The resolved
// credential is attached only to this copy for adapter calls, never persisted.
func (g *Gateway) resolveUpstream(u Upstream) (Upstream, error) {
	encoded, ok := g.cfg.UpstreamSecrets[u.ID]
	if !ok {
		return u, nil
	}
	if u.PasswordEnv != "" {
		return Upstream{}, errors.New("conflicting upstream credentials")
	}
	password, e := g.store.openPassword(u.ID, encoded)
	if e != nil {
		return Upstream{}, e
	}
	return u.WithResolvedPassword(password), nil
}
