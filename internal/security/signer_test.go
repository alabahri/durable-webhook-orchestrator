package security

import (
	"testing"
	"time"
)

func TestHMACSignAndVerify(t *testing.T) {
	secret := "whsec_go_test_123456"
	body := []byte(`{"id":"evt_1","status":"paid"}`)
	now := time.Unix(1700000100, 0)
	hdr := SignPayload(secret, body, now.Unix())

	if !VerifySignature(secret, body, hdr, now.Add(30*time.Second), 300*time.Second) {
		t.Fatal("expected valid HMAC header")
	}
	if VerifySignature(secret, append(body, ' '), hdr, now, 300*time.Second) {
		t.Fatal("expected tampered body rejected")
	}
	if VerifySignature("wrong", body, hdr, now, 300*time.Second) {
		t.Fatal("expected wrong secret rejected")
	}
	if VerifySignature(secret, body, hdr, now.Add(400*time.Second), 300*time.Second) {
		t.Fatal("expected expired timestamp rejected")
	}
}

func TestSSRFTargetValidation(t *testing.T) {
	if err := ValidateTargetURL("https://hooks.slack.com/services/T00/B00/XYZ", false); err != nil {
		t.Fatalf("expected public HTTPS valid, got %v", err)
	}

	blocked := []string{
		"http://127.0.0.1:8080/hook",
		"http://localhost:3000/hook",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.5/internal",
		"http://192.168.1.50/hook",
		"http://[::1]:8080/hook",
		"http://[::ffff:127.0.0.1]/mapped",
		"ftp://example.com/file",
		"https://user:pass@example.com/hook",
	}
	for _, u := range blocked {
		if err := ValidateTargetURL(u, false); err == nil {
			t.Fatalf("expected SSRF URL %q to be blocked", u)
		}
	}
}
