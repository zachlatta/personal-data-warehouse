package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
)

// inlineReviewKind domain-separates inline review MACs from every other MAC
// family in addition to the dedicated purposeInlineReview HKDF subkey.
const inlineReviewKind = "inline-review"

// SignInlineReview returns the signature for a presigned MCP App inline review
// URL covering the request ID and expiry: "<kid>.<mac>", an HMAC under the
// current key's inline-review subkey, named by key id so it keeps verifying
// through a rotation window.
func (s *Service) SignInlineReview(requestID string, exp time.Time) string {
	key := s.keys.current()
	return key.id + "." + base64.RawURLEncoding.EncodeToString(inlineReviewMAC(key.sub[purposeInlineReview], requestID, exp.Unix()))
}

// VerifyInlineReview checks the signature and expiry of a presigned inline
// review URL or form submission.
func (s *Service) VerifyInlineReview(requestID, expRaw, sig string) error {
	if requestID == "" || strings.ContainsAny(requestID, "\r\n") || sig == "" {
		return errors.New("missing request id or signature")
	}
	expUnix, err := strconv.ParseInt(expRaw, 10, 64)
	if err != nil {
		return errors.New("malformed expiry")
	}
	kid, mac, ok := strings.Cut(sig, ".")
	if !ok || kid == "" || mac == "" {
		return errors.New("malformed signature")
	}
	key, known := s.keys.byID(kid)
	if !known {
		return errors.New("signed by an unknown key")
	}
	provided, err := base64.RawURLEncoding.DecodeString(mac)
	if err != nil {
		return errors.New("malformed signature")
	}
	if !hmac.Equal(provided, inlineReviewMAC(key.sub[purposeInlineReview], requestID, expUnix)) {
		return errors.New("signature mismatch")
	}
	if s.now().Unix() > expUnix {
		return errors.New("link expired")
	}
	return nil
}

func inlineReviewMAC(key []byte, requestID string, expUnix int64) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(inlineReviewKind + "\n" + requestID + "\n" + strconv.FormatInt(expUnix, 10)))
	return mac.Sum(nil)
}
