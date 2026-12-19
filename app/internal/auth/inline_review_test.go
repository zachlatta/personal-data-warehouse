package auth

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestInlineReviewSignatureRoundTripAndExpiry(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	svc := NewService([]byte("test-secret"), func() time.Time { return now })

	exp := now.Add(time.Hour)
	expRaw := strconv.FormatInt(exp.Unix(), 10)
	sig := svc.SignInlineReview("req-1", exp)
	if !strings.Contains(sig, ".") {
		t.Fatalf("signature lacks key id prefix: %q", sig)
	}
	if err := svc.VerifyInlineReview("req-1", expRaw, sig); err != nil {
		t.Fatalf("valid signature failed: %v", err)
	}

	// Exact boundary (now == exp) is still valid; 1s later is expired.
	now = exp
	if err := svc.VerifyInlineReview("req-1", expRaw, sig); err != nil {
		t.Fatalf("signature at exact expiry failed: %v", err)
	}
	now = exp.Add(time.Second)
	if err := svc.VerifyInlineReview("req-1", expRaw, sig); err == nil {
		t.Fatal("expired signature verified")
	}
}

func TestInlineReviewSignatureRejectsTamperingAndCrossPurpose(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	svc := NewService([]byte("test-secret"), func() time.Time { return now })

	exp := now.Add(time.Hour)
	expRaw := strconv.FormatInt(exp.Unix(), 10)
	sig := svc.SignInlineReview("req-1", exp)

	// Tampered signature.
	tampered := sig[:len(sig)-1] + "X"
	if tampered == sig {
		tampered = sig[:len(sig)-1] + "Y"
	}
	if err := svc.VerifyInlineReview("req-1", expRaw, tampered); err == nil {
		t.Fatal("tampered signature verified")
	}

	// Wrong request ID.
	if err := svc.VerifyInlineReview("req-2", expRaw, sig); err == nil {
		t.Fatal("signature verified for another request")
	}

	// Tampered expiry.
	later := strconv.FormatInt(exp.Add(time.Hour).Unix(), 10)
	if err := svc.VerifyInlineReview("req-1", later, sig); err == nil {
		t.Fatal("signature verified with altered expiry")
	}

	// Malformed inputs.
	for name, args := range map[string][3]string{
		"empty request":   {"", expRaw, sig},
		"newline request": {"req-1\nreq-2", expRaw, sig},
		"empty exp":       {"req-1", "", sig},
		"non-int exp":     {"req-1", "abc", sig},
		"empty sig":       {"req-1", expRaw, ""},
		"no key id":       {"req-1", expRaw, strings.SplitN(sig, ".", 2)[1]},
		"unknown key id":  {"req-1", expRaw, "bogus." + strings.SplitN(sig, ".", 2)[1]},
		"bad base64":      {"req-1", expRaw, strings.SplitN(sig, ".", 2)[0] + ".not!base64"},
	} {
		if err := svc.VerifyInlineReview(args[0], args[1], args[2]); err == nil {
			t.Errorf("%s verified unexpectedly", name)
		}
	}

	// Cross-purpose isolation: an object download signature must never verify
	// as an inline review signature, and vice versa.
	objSig := svc.SignObjectDownload("req-1", "", exp)
	if err := svc.VerifyInlineReview("req-1", expRaw, objSig); err == nil {
		t.Fatal("object download signature verified as inline review")
	}
	if err := svc.VerifyObjectDownload("req-1", "", expRaw, sig); err == nil {
		t.Fatal("inline review signature verified as object download")
	}
}

func TestInlineReviewSignatureSurvivesKeyRotation(t *testing.T) {
	now := func() time.Time { return time.Unix(1000, 0) }
	oldSvc := NewService([]byte("old-secret"), now)
	during := NewServiceWithKeyring(NewKeyring([]byte("new-secret"), []byte("old-secret")), now)
	after := NewService([]byte("new-secret"), now)

	exp := time.Unix(2000, 0)
	sig := oldSvc.SignInlineReview("req-rot", exp)

	if err := oldSvc.VerifyInlineReview("req-rot", "2000", sig); err != nil {
		t.Fatalf("old key: %v", err)
	}
	if err := during.VerifyInlineReview("req-rot", "2000", sig); err != nil {
		t.Fatalf("rotation window: %v", err)
	}
	if err := after.VerifyInlineReview("req-rot", "2000", sig); err == nil {
		t.Fatal("signature verified after old key was retired")
	}
}
