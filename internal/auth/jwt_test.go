package auth

import (
	"testing"
	"time"
)

func TestSignAndVerifyHS256(t *testing.T) {
	secret := []byte("super-secret-signing-key")
	now := time.Unix(1700000000, 0)

	tok, err := SignHS256(Claims{
		Subject:   "cust_123",
		Tier:      "enterprise",
		Issuer:    "go-edge-infra",
		IssuedAt:  now.Unix(),
		ExpiresAt: now.Add(time.Hour).Unix(),
	}, secret)
	if err != nil {
		t.Fatalf("SignHS256 failed: %v", err)
	}

	claims, err := VerifyHS256(tok, secret, now.Add(5*time.Minute))
	if err != nil {
		t.Fatalf("VerifyHS256 failed: %v", err)
	}
	if claims.Subject != "cust_123" || claims.Tier != "enterprise" {
		t.Fatalf("unexpected claims: %+v", claims)
	}

	// Tampered signature must fail.
	if _, err := VerifyHS256(tok+"x", secret, now); err == nil {
		t.Fatal("expected error for tampered token")
	}

	// Expired token must fail.
	if _, err := VerifyHS256(tok, secret, now.Add(2*time.Hour)); err == nil {
		t.Fatal("expected error for expired token")
	}
}

func BenchmarkVerifyHS256(b *testing.B) {
	secret := []byte("super-secret-signing-key")
	now := time.Unix(1700000000, 0)
	tok, err := SignHS256(Claims{
		Subject:   "bench_client",
		Tier:      "pro",
		ExpiresAt: now.Add(time.Hour).Unix(),
	}, secret)
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := VerifyHS256(tok, secret, now); err != nil {
			b.Fatal(err)
		}
	}
}
