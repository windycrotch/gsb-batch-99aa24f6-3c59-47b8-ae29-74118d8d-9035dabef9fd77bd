// Package secret seals credentials at rest.
//
// WHY this package exists: OIDC client secrets must survive a database
// backup without becoming readable to anyone who copies the SQLite file.
// Sealing happens at the storage boundary — the last place plaintext may
// legally exist — and only AES-256-GCM from the standard library is used,
// so there is no homemade cryptography to review or rotate incorrectly.
package secret

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
)

// KeyLength is the required master-key size in bytes: AES-256 accepts
// exactly 32 bytes, and a shorter key must never be silently stretched.
const KeyLength = 32

// Box seals and unseals credentials with one AES-256-GCM key.
//
// WHY a struct instead of package functions: the key is deployment state,
// not global state. Constructing a Box is the one place a key is validated,
// so callers cannot end up with a half-initialized cipher.
type Box struct {
	aead cipher.AEAD
}

// NewBox builds a sealer from a 32-byte master key. A wrong-sized key fails
// loudly: accepting it would either panic later or weaken the cipher.
func NewBox(key []byte) (*Box, error) {
	if len(key) != KeyLength {
		return nil, fmt.Errorf("secret: new box: key must be %d bytes, got %d", KeyLength, len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("secret: new box: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("secret: new box: %w", err)
	}
	return &Box{aead: aead}, nil
}

// Seal encrypts one plaintext, returning nonce|ciphertext. A fresh random
// 96-bit nonce per call means the same secret seals differently every time,
// so ciphertext equality never leaks plaintext equality.
func (b *Box) Seal(plain []byte) ([]byte, error) {
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("secret: seal: %w", err)
	}
	return b.aead.Seal(nonce, nonce, plain, nil), nil
}

// Unseal authenticates and decrypts one nonce|ciphertext blob. A flipped
// bit, a truncated blob, or the wrong key all fail with an error — never
// partial or garbled plaintext.
func (b *Box) Unseal(sealed []byte) ([]byte, error) {
	nonceSize := b.aead.NonceSize()
	if len(sealed) < nonceSize {
		return nil, errors.New("secret: unseal: sealed value is too short")
	}
	return b.aead.Open(nil, sealed[:nonceSize], sealed[nonceSize:], nil)
}
