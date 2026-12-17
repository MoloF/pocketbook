package canary

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

const (
	// hitsShown is how many hits the report names; the budget is their
	// number, which the report gives in full.
	hitsShown = 20
	// chunkBytes is what the streams are read in.
	chunkBytes = 1 << 20
)

// Form is one way the token may be written: its name and its bytes.
type Form struct {
	name    string
	pattern []byte
}

// Forms are the token's forms searched for: as it is, in hex of either case,
// and in base64 of both alphabets wherever it may start within a three-byte
// group. A base64 form keeps only its stable core: the characters that come
// from the token alone, whatever stands before and after it.
func Forms(token string) []Form {
	lower := hex.EncodeToString([]byte(token))
	forms := []Form{{"raw", []byte(token)}, {"hex", []byte(lower)}}
	// A token of letters up to i and digits has no letter in its hex.
	if upper := strings.ToUpper(lower); upper != lower {
		forms = append(forms, Form{"HEX", []byte(upper)})
	}
	for shift := range 3 {
		// The token starts shift bytes into a group of three: the first
		// (3-shift)%3 bytes of it share their group with bytes before it.
		skip := (3 - shift) % 3
		whole := (len(token) - skip) / 3 * 3
		core := []byte(token[skip : skip+whole])
		for _, alphabet := range []struct {
			name     string
			encoding *base64.Encoding
		}{{"base64", base64.RawStdEncoding}, {"base64url", base64.RawURLEncoding}} {
			pattern := []byte(alphabet.encoding.EncodeToString(core))
			if slices.ContainsFunc(forms, func(f Form) bool { return bytes.Equal(f.pattern, pattern) }) {
				continue
			}
			forms = append(forms, Form{fmt.Sprintf("%s shift %d", alphabet.name, shift), pattern})
		}
	}
	return forms
}

// Hit is one form of the token found in one place.
type Hit struct {
	Source string `json:"source"`
	Form   string `json:"form"`
}

// Source is one source the canary searched: what it is, how many
// bytes and items it held. Items are lines, frames of spans, messages of
// Kafka or rows.
type Source struct {
	Name  string `json:"name"`
	Bytes int64  `json:"bytes"`
	Items int64  `json:"items"`
}

// scanner searches bytes for the forms of the token.
type scanner struct {
	forms   []Form
	overlap int
	hits    int
	shown   []Hit
}

func newScanner(token string) *scanner {
	s := &scanner{forms: Forms(token)}
	for _, form := range s.forms {
		s.overlap = max(s.overlap, len(form.pattern)-1)
	}
	return s
}

func (s *scanner) hit(source, form string) {
	s.hits++
	if len(s.shown) < hitsShown {
		s.shown = append(s.shown, Hit{Source: source, Form: form})
	}
}

// scan searches one item, a message or a field of one, and counts every
// place a form is found.
func (s *scanner) scan(source string, data []byte) {
	s.scanWindow(source, data, 0)
}

// scanWindow searches a window of a stream and counts every place a form is
// found that ends past its first kept bytes: a place that ends within them
// was found with the chunk before.
func (s *scanner) scanWindow(source string, window []byte, kept int) {
	for _, form := range s.forms {
		for i := 0; i <= len(window)-len(form.pattern); {
			at := bytes.Index(window[i:], form.pattern)
			if at < 0 {
				break
			}
			if i+at+len(form.pattern) > kept {
				s.hit(source, form.name)
			}
			i += at + 1
		}
	}
}

// stream searches a stream as it is read, chunk by chunk: the end of a
// chunk is kept and searched again with the next, so that a form across two
// chunks is found, and found once.
func (s *scanner) stream(source string, r io.Reader) (read int64, err error) {
	var kept []byte
	chunk := make([]byte, chunkBytes)
	for {
		n, readErr := r.Read(chunk)
		if n > 0 {
			read += int64(n)
			window := append(kept, chunk[:n]...)
			s.scanWindow(source, window, len(kept))
			kept = slices.Clone(window[max(len(window)-s.overlap, 0):])
		}
		if errors.Is(readErr, io.EOF) {
			return read, nil
		}
		if readErr != nil {
			return read, readErr
		}
	}
}

// lineCounter counts the lines of what is read through it.
type lineCounter struct {
	r     io.Reader
	lines int64
}

func (c *lineCounter) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.lines += int64(bytes.Count(p[:n], []byte{'\n'}))
	return n, err
}

// finder tells whether a stream written to it holds one of its strings, also
// across the writes.
type finder struct {
	wanted [][]byte
	tail   []byte
	keep   int
	found  bool
}

func newFinder(wanted []string) *finder {
	f := &finder{}
	for _, w := range wanted {
		f.wanted = append(f.wanted, []byte(w))
		f.keep = max(f.keep, len(w)-1)
	}
	return f
}

func (f *finder) Write(p []byte) (int, error) {
	if f.found || len(f.wanted) == 0 {
		return len(p), nil
	}
	window := append(f.tail, p...)
	for _, w := range f.wanted {
		if bytes.Contains(window, w) {
			f.found = true
			return len(p), nil
		}
	}
	f.tail = append([]byte(nil), window[max(0, len(window)-f.keep):]...)
	return len(p), nil
}
