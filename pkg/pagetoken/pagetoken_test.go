package pagetoken

import (
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

var testID = uuid.MustParse("01938a6e-5f00-7c3a-9d2e-4b1f0a6c8e21")

// A token is the form the lists gave before the package: a client holding
// one still gets its next page.
func TestEncode(t *testing.T) {
	at := time.Date(2026, 12, 17, 9, 30, 0, 123456789, time.UTC)
	want := base64.RawURLEncoding.EncodeToString([]byte("1797499800123456_" + testID.String()))
	if got := Encode(at, testID); got != want {
		t.Errorf("Encode = %q, want %q", got, want)
	}
}

func TestDecode(t *testing.T) {
	moscow := time.FixedZone("MSK", 3*60*60)
	tests := []struct {
		name    string
		token   string
		wantAt  time.Time
		wantErr error
	}{
		{
			name:   "a token of a time in another zone",
			token:  Encode(time.Date(2026, 12, 17, 12, 30, 0, 123456789, moscow), testID),
			wantAt: time.Date(2026, 12, 17, 9, 30, 0, 123456000, time.UTC),
		},
		{name: "the first moment of the epoch", token: Encode(time.UnixMicro(0), testID), wantAt: time.UnixMicro(0).UTC()},
		{name: "empty", token: "", wantErr: ErrToken},
		{name: "not base64", token: "page 2", wantErr: ErrToken},
		{name: "no separator", token: base64.RawURLEncoding.EncodeToString([]byte("1797499800123456")), wantErr: ErrToken},
		{name: "a time that is no number", token: base64.RawURLEncoding.EncodeToString([]byte("noon_" + testID.String())), wantErr: ErrToken},
		{name: "an id that is no UUID", token: base64.RawURLEncoding.EncodeToString([]byte("1797499800123456_42")), wantErr: ErrToken},
		{name: "padded base64", token: base64.URLEncoding.EncodeToString([]byte("1797499800123456_" + testID.String())), wantErr: ErrToken},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			at, id, err := Decode(tt.token)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Decode = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				return
			}
			if !at.Equal(tt.wantAt) || at.Location() != time.UTC || id != testID {
				t.Errorf("Decode = %v, %s; want %v in UTC, %s", at, id, tt.wantAt, testID)
			}
		})
	}
}

// A token of a list ordered by id is the form ListEntries and ListBrands gave
// before the package.
func TestEncodeID(t *testing.T) {
	want := base64.RawURLEncoding.EncodeToString([]byte(testID.String()))
	if got := EncodeID(testID); got != want {
		t.Errorf("EncodeID = %q, want %q", got, want)
	}
}

func TestDecodeID(t *testing.T) {
	tests := []struct {
		name    string
		token   string
		wantErr error
	}{
		{name: "a token of EncodeID", token: EncodeID(testID)},
		{name: "empty", token: "", wantErr: ErrToken},
		{name: "not base64", token: "page 2", wantErr: ErrToken},
		{name: "no UUID", token: base64.RawURLEncoding.EncodeToString([]byte("42")), wantErr: ErrToken},
		{name: "a token of Encode", token: Encode(time.UnixMicro(0), testID), wantErr: ErrToken},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			id, err := DecodeID(tt.token)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("DecodeID = %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr == nil && id != testID {
				t.Errorf("DecodeID = %s, want %s", id, testID)
			}
		})
	}
}
