package pii

import (
	"bytes"
	"testing"
)

// T-0015 AC-01: every sealing draws a nonce of its own. The same value
// sealed again for the same player and field, and the same data key wrapped
// again, come out with another nonce and other bytes: GCM that meets one
// nonce twice under one key gives away the XOR of the two values and the
// key of its tag. Two data keys differ too.
func TestEverySealingDrawsANonceOfItsOwn(t *testing.T) {
	keys := testKeys(t)
	dataKey, err := NewDataKey()
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := NewDataKey()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(dataKey, otherKey) {
		t.Fatal("two data keys are the same bytes")
	}
	tests := []struct {
		name string
		seal func() ([]byte, error)
	}{
		{"a field", func() ([]byte, error) {
			return Seal(dataKey, testPlayer, "email", []byte("marker-nonce@example.test"))
		}},
		{"a data key", func() ([]byte, error) { return keys.Wrap(testPlayer, dataKey) }},
	}
	const sealings = 3
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			nonces, ciphertexts := map[string]bool{}, map[string]bool{}
			for range sealings {
				sealed, err := tt.seal()
				if err != nil {
					t.Fatal(err)
				}
				nonce := string(sealed[1 : 1+nonceLength])
				if nonces[nonce] {
					t.Fatalf("a nonce came twice in %d sealings of the same value", sealings)
				}
				nonces[nonce] = true
				ciphertexts[string(sealed[1+nonceLength:])] = true
			}
			if len(ciphertexts) != sealings {
				t.Fatalf("%d sealings of the same value gave %d ciphertexts, want %d", sealings, len(ciphertexts), sealings)
			}
		})
	}
}
