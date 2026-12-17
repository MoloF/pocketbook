// Package pagetoken is the cursor of a paged list: the row a page ends
// with, as the opaque string a client hands back for the next page. A list
// ordered by a time and an id names the row by both, Encode and Decode; a
// list ordered by id alone by the id, EncodeID and DecodeID.
//
// The time is kept in microseconds, as PostgreSQL keeps a timestamp, so the
// row the token names compares equal to the one in the table. The string is
// not signed: a token says where a page starts, never what a client may see.
//
// Process plumbing (MEC-PACKAGES).
package pagetoken

import (
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// ErrToken is a string that is no token of Encode or EncodeID.
var ErrToken = errors.New("pagetoken: not a page token")

// Encode returns the token of the row at (at, id).
func Encode(at time.Time, id uuid.UUID) string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(at.UnixMicro(), 10) + "_" + id.String()))
}

// Decode returns the row a token of Encode names, its time in UTC. Any other
// string, the empty one included, is ErrToken.
func Decode(token string) (time.Time, uuid.UUID, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return time.Time{}, uuid.Nil, ErrToken
	}
	micros, rawID, found := strings.Cut(string(decoded), "_")
	if !found {
		return time.Time{}, uuid.Nil, ErrToken
	}
	at, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return time.Time{}, uuid.Nil, ErrToken
	}
	id, err := uuid.Parse(rawID)
	if err != nil {
		return time.Time{}, uuid.Nil, ErrToken
	}
	return time.UnixMicro(at).UTC(), id, nil
}

// EncodeID returns the token of the row with id, in a list ordered by id.
func EncodeID(id uuid.UUID) string {
	return base64.RawURLEncoding.EncodeToString([]byte(id.String()))
}

// DecodeID returns the id a token of EncodeID names. Any other string, the
// empty one included, is ErrToken.
func DecodeID(token string) (uuid.UUID, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return uuid.Nil, ErrToken
	}
	id, err := uuid.ParseBytes(decoded)
	if err != nil {
		return uuid.Nil, ErrToken
	}
	return id, nil
}
