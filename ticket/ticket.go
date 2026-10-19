// Package ticket signs ticket codes. A code is the ticket's ID and an HMAC
// of it, so the gate tells a forged code from a real one before it looks
// the ticket up; whether a real one was used already is the database's to
// say.
package ticket

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"strings"
)

// MinSecret is the shortest secret a Signer takes.
const MinSecret = 32

// macLen is how many characters of the MAC a code carries: 26 base32
// characters, 130 bits.
const macLen = 26

var enc = base32.StdEncoding.WithPadding(base32.NoPadding)

// Signer makes and checks codes with one secret.
type Signer struct{ key []byte }

// New returns a signer with secret, at least MinSecret bytes long.
func New(secret string) (Signer, error) {
	if len(secret) < MinSecret {
		return Signer{}, errors.New("ticket: the secret needs at least 32 bytes")
	}
	return Signer{key: []byte(secret)}, nil
}

func (s Signer) mac(id string) string {
	m := hmac.New(sha256.New, s.key)
	m.Write([]byte(id))
	return enc.EncodeToString(m.Sum(nil))[:macLen]
}

// Code returns the code of the ticket id. id must not contain '~'.
func (s Signer) Code(id string) string { return id + "~" + s.mac(id) }

// Parse returns the ticket ID a code was signed for, or false if the code
// is not one of this signer's.
func (s Signer) Parse(code string) (string, bool) {
	id, mac, ok := strings.Cut(strings.TrimSpace(code), "~")
	if !ok || id == "" || len(mac) != macLen {
		return "", false
	}
	return id, hmac.Equal([]byte(strings.ToUpper(mac)), []byte(s.mac(id)))
}
