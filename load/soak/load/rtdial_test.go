package load

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"
)

// The end of the session is read out of a ticket's payload; a ticket of
// another shape is refused.
func TestSessionEnd(t *testing.T) {
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"player_id":"p","brand_id":"b","exp":1,"session_exp":1765454400000}`))
	got, err := sessionEnd("v1." + payload + ".c2ln")
	if err != nil || !got.Equal(time.UnixMilli(1765454400000)) {
		t.Errorf("sessionEnd = %s, %v; want the session_exp of the payload", got, err)
	}
	for _, bad := range []string{"", "v1.only", "v1.!!!.sig", "v1." + base64.RawURLEncoding.EncodeToString([]byte(`{"exp":1}`)) + ".sig"} {
		if _, err := sessionEnd(bad); err == nil {
			t.Errorf("sessionEnd(%q) took it, want an error", bad)
		}
	}
}

// An error of the HTTP client quotes its address, which carries the ticket
// of a WebSocket: the harness keeps only the operation and the cause.
func TestWithoutURL(t *testing.T) {
	err := withoutURL(&url.Error{Op: "Get", URL: "ws://127.0.0.1:8086/ws?ticket=v1.secret.sig", Err: errors.New("connection refused")})
	if strings.Contains(err.Error(), "secret") || !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("withoutURL = %q, want the cause without the address", err)
	}
}

// The socket of the slow probe holds little: a server that writes to it
// once it has stopped reading is held up within 1 MB, far below the 1.5 MB
// a round of the probe asks for, so the queue of the service fills behind
// it. A write held up for a second counts as held up.
func TestSmallSocket_holdsLittle(t *testing.T) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	accepted := make(chan net.Conn, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			accepted <- conn
		}
		close(accepted)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := (&net.Dialer{Control: smallSocket}).DialContext(ctx, "tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial with the socket of the slow probe: %v", err)
	}
	defer func() { _ = client.Close() }()
	server := <-accepted
	if server == nil {
		t.Fatal("no connection was accepted")
	}
	defer func() { _ = server.Close() }()

	// The probe reads its first snapshots at once before it stops.
	chunk := make([]byte, 1400)
	read := make(chan error, 1)
	go func() {
		_, err := io.CopyN(io.Discard, client, 128*1400)
		read <- err
	}()
	for range 128 {
		if _, err := server.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	held := 0
	for held < 8<<20 {
		if err := server.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		n, err := server.Write(chunk)
		held += n
		if err != nil {
			break
		}
	}
	t.Logf("the socket of the probe held %d KB before a write was held up", held>>10)
	if held >= 1<<20 {
		t.Errorf("the socket of the probe held %d KB before a write was held up, want less than 1 MB", held>>10)
	}
}
