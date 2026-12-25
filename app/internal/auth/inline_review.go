package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"
)

// Inline MAC kinds domain-separate the inline frames' MACs from every other
// MAC family, in addition to each one's dedicated HKDF subkey: a mutation
// inline review signature (purposeInlineReview) never verifies as an
// approval token one (purposeInlineApprovalToken), or the reverse.
const (
	inlineReviewKind        = "inline-review"
	inlineReviewGrantKind   = "inline-review-grant"
	inlineApprovalTokenKind = "inline-approval-token"
)

// SignInlineReview returns the signature for a presigned MCP App inline review
// URL covering the request ID and expiry: "<kid>.<mac>", an HMAC under the
// current key's inline-review subkey, named by key id so it keeps verifying
// through a rotation window.
func (s *Service) SignInlineReview(requestID string, exp time.Time) string {
	return s.signInline(purposeInlineReview, inlineReviewKind, requestID, exp)
}

// VerifyInlineReview checks the signature and expiry of a presigned inline
// review URL or form submission.
func (s *Service) VerifyInlineReview(requestID, expRaw, sig string) error {
	return s.verifyInline(purposeInlineReview, inlineReviewKind, requestID, expRaw, sig)
}

// SignInlineApprovalToken signs the presigned inline frame of one approval
// token request (mutations/approval_token_inline.go). The signature only
// lets the frame show the request; deciding it needs Zach's own credential.
func (s *Service) SignInlineApprovalToken(tokenID string, exp time.Time) string {
	return s.signInline(purposeInlineApprovalToken, inlineApprovalTokenKind, tokenID, exp)
}

// VerifyInlineApprovalToken checks a presigned approval token frame's
// signature and expiry.
func (s *Service) VerifyInlineApprovalToken(tokenID, expRaw, sig string) error {
	return s.verifyInline(purposeInlineApprovalToken, inlineApprovalTokenKind, tokenID, expRaw, sig)
}

// MatchesMasterSecret reports, in constant time, whether secret is the
// current master secret (PDW_SECRET_TOKEN). Like the OAuth consent page,
// it takes only the current secret, never a previous one in the ring.
func (s *Service) MatchesMasterSecret(secret string) bool {
	current := s.keys.current().secret
	if len(current) == 0 || secret == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(secret), current) == 1
}

func (s *Service) signInline(purpose, kind, id string, exp time.Time) string {
	key := s.keys.current()
	return key.id + "." + base64.RawURLEncoding.EncodeToString(inlineMAC(key.sub[purpose], kind, id, exp.Unix()))
}

func (s *Service) verifyInline(purpose, kind, id, expRaw, sig string) error {
	if id == "" || strings.ContainsAny(id, "\r\n") || sig == "" {
		return errors.New("missing id or signature")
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
	if !hmac.Equal(provided, inlineMAC(key.sub[purpose], kind, id, expUnix)) {
		return errors.New("signature mismatch")
	}
	if s.now().Unix() > expUnix {
		return errors.New("link expired")
	}
	return nil
}

func inlineMAC(key []byte, kind, id string, expUnix int64) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(kind + "\n" + id + "\n" + strconv.FormatInt(expUnix, 10)))
	return mac.Sum(nil)
}
