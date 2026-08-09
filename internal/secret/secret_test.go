package secret

import "testing"

func TestRoundTrip(t *testing.T) {
	box, err := NewBox("a-passphrase")
	if err != nil {
		t.Fatal(err)
	}

	for _, plain := range []string{"", "postgres://u:p@host:5432/db?sslmode=require", "unicode ✓ café"} {
		token, err := box.Encrypt(plain)
		if err != nil {
			t.Fatalf("encrypt %q: %v", plain, err)
		}

		if token == plain {
			t.Errorf("ciphertext equals plaintext for %q", plain)
		}

		got, err := box.Decrypt(token)
		if err != nil {
			t.Fatalf("decrypt: %v", err)
		}

		if got != plain {
			t.Errorf("round trip: got %q, want %q", got, plain)
		}
	}
}

func TestEncryptIsNondeterministic(t *testing.T) {
	box, _ := NewBox("k")
	a, _ := box.Encrypt("same")
	b, _ := box.Encrypt("same")

	if a == b {
		t.Error("two encryptions of the same value should differ (random nonce)")
	}
}

func TestWrongKeyFails(t *testing.T) {
	a, _ := NewBox("key-a")
	b, _ := NewBox("key-b")

	token, _ := a.Encrypt("secret")
	if _, err := b.Decrypt(token); err == nil {
		t.Error("decrypt with the wrong key should fail")
	}
}

func TestTamperFails(t *testing.T) {
	box, _ := NewBox("k")
	token, _ := box.Encrypt("secret")

	// Flip a character in the middle of the token.
	bad := []byte(token)
	bad[len(bad)/2] ^= 0x01

	if _, err := box.Decrypt(string(bad)); err == nil {
		t.Error("decrypt of tampered ciphertext should fail")
	}
}
