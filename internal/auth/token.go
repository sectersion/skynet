package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"strings"
)

// Run tokens are minted per connector execution so the core never has to hand a
// connector a long-lived credential: the token names one source and one run, and
// stops being useful when the run ends.
func MintRunToken(secret, sourceID, runID string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("run|" + sourceID + "|" + runID))
	return "r1." +
		base64.RawURLEncoding.EncodeToString([]byte(sourceID)) + "." +
		base64.RawURLEncoding.EncodeToString([]byte(runID)) + "." +
		hex.EncodeToString(mac.Sum(nil))
}

func ParseRunToken(secret, token string) (sourceID, runID string, ok bool) {
	parts := strings.Split(token, ".")
	if len(parts) != 4 || parts[0] != "r1" {
		return "", "", false
	}
	src, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return "", "", false
	}
	run, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return "", "", false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte("run|" + string(src) + "|" + string(run)))
	if !hmac.Equal([]byte(hex.EncodeToString(mac.Sum(nil))), []byte(parts[3])) {
		return "", "", false
	}
	return string(src), string(run), true
}
