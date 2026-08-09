// Package secret encrypts sensitive values (database connection strings) before
// they are written to the control store. It uses AES-256-GCM with a key derived
// from a passphrase, so a leaked database dump does not leak DSNs.
package secret

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

// devPassphrase is used when MARATHON_SECRET is unset — fine for local/dev, but
// production deployments must set MARATHON_SECRET to protect stored DSNs.
const devPassphrase = "marathon-insecure-dev-secret"

var errCiphertext = errors.New("malformed ciphertext")

// Box encrypts and decrypts strings with a fixed key.
type Box struct {
	aead cipher.AEAD
}

// NewBox derives a 256-bit key from the passphrase (SHA-256) and returns a Box.
func NewBox(passphrase string) (*Box, error) {
	key := sha256.Sum256([]byte(passphrase))

	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, fmt.Errorf("new cipher: %w", err)
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("new gcm: %w", err)
	}

	return &Box{aead: aead}, nil
}

// Encrypt returns a base64 token of nonce||ciphertext.
func (b *Box) Encrypt(plaintext string) (string, error) {
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("read nonce: %w", err)
	}

	sealed := b.aead.Seal(nonce, nonce, []byte(plaintext), nil)

	return base64.StdEncoding.EncodeToString(sealed), nil
}

// Decrypt reverses Encrypt. It fails if the token was tampered with.
func (b *Box) Decrypt(token string) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(token)
	if err != nil {
		return "", fmt.Errorf("%w: %v", errCiphertext, err)
	}

	ns := b.aead.NonceSize()
	if len(raw) < ns {
		return "", errCiphertext
	}

	nonce, body := raw[:ns], raw[ns:]

	plain, err := b.aead.Open(nil, nonce, body, nil)
	if err != nil {
		return "", fmt.Errorf("%w: %v", errCiphertext, err)
	}

	return string(plain), nil
}

var (
	defaultBox  *Box
	defaultOnce sync.Once
)

// Default returns the process Box, built once from MARATHON_SECRET (or the dev
// passphrase if unset).
func Default() *Box {
	defaultOnce.Do(func() {
		pass := os.Getenv("MARATHON_SECRET")
		if pass == "" {
			pass = devPassphrase
		}

		// A SHA-256 key never makes NewBox fail, so the error is unreachable.
		defaultBox, _ = NewBox(pass)
	})

	return defaultBox
}
