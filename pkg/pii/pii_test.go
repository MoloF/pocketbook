package pii

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

const (
	testPlayer = "019b2400-0000-7000-8000-000000000001"
	testBrand  = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
)

func testKeys(t *testing.T) *Keys {
	t.Helper()
	keys, err := NewKeys([]byte(strings.Repeat("m", 32)), []byte(strings.Repeat("i", 32)))
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

// The keys come from two secrets of 32 bytes at least, which differ; any
// other pair stops the start of the service with the name of its variable.
func TestNewKeysRefusesWeakOrEqualSecrets(t *testing.T) {
	long := strings.Repeat("s", 32)
	tests := []struct {
		name           string
		master, index  string
		wantErrContain string
	}{
		{"short master", strings.Repeat("s", 31), long + "x", "PLAYER_MASTER_KEY"},
		{"empty master", "", long, "PLAYER_MASTER_KEY"},
		{"short index", long, "short", "PLAYER_BLIND_INDEX_KEY"},
		{"the same secret twice", long, long, "must differ"},
		{"two good secrets", long, long + "x", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewKeys([]byte(tt.master), []byte(tt.index))
			switch {
			case tt.wantErrContain == "" && err != nil:
				t.Fatalf("NewKeys = %v, want no error", err)
			case tt.wantErrContain != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErrContain)):
				t.Fatalf("NewKeys = %v, want an error naming %s", err, tt.wantErrContain)
			}
		})
	}
}

// T-0015 AC-01: a field is sealed, not copied: the ciphertext holds neither
// the value nor its hex, it opens with the data key of its player for its
// field, and nowhere else: another player, another field, another key or a
// changed byte do not open it.
func TestSealedFieldOpensOnlyInItsPlace(t *testing.T) {
	value := []byte("marker-ac01-full-name")
	dataKey, err := NewDataKey()
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := Seal(dataKey, testPlayer, "full_name", value)
	if err != nil {
		t.Fatal(err)
	}
	if len(sealed) != Overhead+len(value) || sealed[0] != version {
		t.Fatalf("sealed is %d bytes starting with %d, want %d starting with the version %d", len(sealed), sealed[0], Overhead+len(value), version)
	}
	for _, form := range [][]byte{value, []byte(hex.EncodeToString(value))} {
		if bytes.Contains(sealed, form) {
			t.Fatalf("the ciphertext holds %q", form)
		}
	}
	opened, err := Open(dataKey, testPlayer, "full_name", sealed)
	if err != nil || !bytes.Equal(opened, value) {
		t.Fatalf("Open = %q, %v, want %q", opened, err, value)
	}

	otherKey, err := NewDataKey()
	if err != nil {
		t.Fatal(err)
	}
	changed := bytes.Clone(sealed)
	changed[len(changed)-1] ^= 1
	wrongVersion := bytes.Clone(sealed)
	wrongVersion[0] = 2
	tests := []struct {
		name          string
		key           []byte
		player, field string
		sealed        []byte
	}{
		{"another player", dataKey, "019b2400-0000-7000-8000-000000000002", "full_name", sealed},
		{"another field", dataKey, testPlayer, "email", sealed},
		{"another data key", otherKey, testPlayer, "full_name", sealed},
		{"a changed byte", dataKey, testPlayer, "full_name", changed},
		{"another version", dataKey, testPlayer, "full_name", wrongVersion},
		{"too short", dataKey, testPlayer, "full_name", sealed[:Overhead-1]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Open(tt.key, tt.player, tt.field, tt.sealed); !errors.Is(err, ErrOpen) {
				t.Fatalf("Open = %v, want ErrOpen", err)
			}
		})
	}
}

// A data key is wrapped for its player by the master key: 61 bytes, which
// open with the same keys for the same player only.
func TestWrappedKeyOpensForItsPlayerOnly(t *testing.T) {
	keys := testKeys(t)
	dataKey, err := NewDataKey()
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := keys.Wrap(testPlayer, dataKey)
	if err != nil {
		t.Fatal(err)
	}
	if len(wrapped) != WrappedKeyLength || WrappedKeyLength != 61 {
		t.Fatalf("the wrapped key is %d bytes, want %d = 61", len(wrapped), WrappedKeyLength)
	}
	unwrapped, err := keys.Unwrap(testPlayer, wrapped)
	if err != nil || !bytes.Equal(unwrapped, dataKey) {
		t.Fatalf("Unwrap = %x, %v", unwrapped, err)
	}
	if _, err := keys.Unwrap("019b2400-0000-7000-8000-000000000002", wrapped); !errors.Is(err, ErrOpen) {
		t.Fatalf("Unwrap for another player = %v, want ErrOpen", err)
	}
	other, err := NewKeys([]byte(strings.Repeat("M", 32)), []byte(strings.Repeat("i", 32)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Unwrap(testPlayer, wrapped); !errors.Is(err, ErrOpen) {
		t.Fatalf("Unwrap with another master key = %v, want ErrOpen", err)
	}
	if _, err := keys.Wrap(testPlayer, dataKey[:31]); err == nil {
		t.Fatal("Wrap took a data key of 31 bytes")
	}
}

// T-0015 AC-02: the index of an email does not depend on how it is written,
// and does depend on the brand and on the key of the index.
func TestBlindIndexNormalizesTheEmailAndBindsTheBrand(t *testing.T) {
	keys := testKeys(t)
	base := keys.BlindIndex(testBrand, "player@example.test")
	if len(base) != IndexLength {
		t.Fatalf("the index is %d bytes, want %d", len(base), IndexLength)
	}
	for _, same := range []string{"Player@Example.TEST", "  player@example.test\t", "\nPLAYER@EXAMPLE.TEST "} {
		if !bytes.Equal(keys.BlindIndex(testBrand, same), base) {
			t.Errorf("the index of %q differs from that of player@example.test", same)
		}
	}
	if bytes.Equal(keys.BlindIndex("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", "player@example.test"), base) {
		t.Error("the same email has the same index in another brand")
	}
	if bytes.Equal(keys.BlindIndex(testBrand, "other@example.test"), base) {
		t.Error("another email has the same index")
	}
	other, err := NewKeys([]byte(strings.Repeat("m", 32)), []byte(strings.Repeat("I", 32)))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(other.BlindIndex(testBrand, "player@example.test"), base) {
		t.Error("another key of the index gives the same index")
	}
	if bytes.Contains(base, []byte("player")) {
		t.Error("the index holds the email")
	}
}
