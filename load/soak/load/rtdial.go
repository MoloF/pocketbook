package load

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/coder/websocket"

	"github.com/MoloF/pocketbook/load/soak/harness"
)

const (
	// smallReceiveBuffer and probeSegment make the socket of the slow probe
	// hold little, so that its queue in the service fills before the
	// buffers of the sockets have taken everything it asked for. Linux
	// sizes the send buffer of the service by the peer's segment: on the
	// loopback, with 64 KB segments, it held 1.6 MB for a client that had
	// stopped reading, and the probe's queue never filled on the CI runner;
	// with 1 KB segments it holds about 50 KB. macOS holds about 600 KB with
	// the small receive buffer alone.
	smallReceiveBuffer = 4 << 10
	probeSegment       = 1 << 10
)

// ticketDesk gives the users of the run their tickets through BFF, as a
// client takes one.
type ticketDesk struct {
	url    string
	client *http.Client
	realm  *realm
}

// ticket returns a ticket of the user and the end of the session it names.
func (d *ticketDesk) ticket(ctx context.Context, user string) (string, time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, d.url+"/realtime/ticket", nil)
	if err != nil {
		return "", time.Time{}, err
	}
	request.Header.Set("Authorization", "Bearer "+d.realm.accessToken(user))
	response, err := d.client.Do(request)
	if err != nil {
		return "", time.Time{}, withoutURL(err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, harness.MaxAnswerBytes))
	if err != nil {
		return "", time.Time{}, err
	}
	if response.StatusCode != http.StatusOK {
		return "", time.Time{}, fmt.Errorf("POST /realtime/ticket: status %d", response.StatusCode)
	}
	var answer struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return "", time.Time{}, fmt.Errorf("the answer of POST /realtime/ticket: %w", err)
	}
	end, err := sessionEnd(answer.Ticket)
	if err != nil {
		return "", time.Time{}, err
	}
	return answer.Ticket, end, nil
}

// guestTicket returns a ticket of a guest of the brand: POST
// /realtime/guest-ticket of BFF, which takes no token.
func (d *ticketDesk) guestTicket(ctx context.Context, brand string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	body, err := json.Marshal(map[string]string{"brand_id": brand})
	if err != nil {
		return "", err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, d.url+"/realtime/guest-ticket", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	response, err := d.client.Do(request)
	if err != nil {
		return "", withoutURL(err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(response.Body, harness.MaxAnswerBytes))
	if err != nil {
		return "", err
	}
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("POST /realtime/guest-ticket: status %d", response.StatusCode)
	}
	var issued struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(answer, &issued); err != nil {
		return "", fmt.Errorf("the answer of POST /realtime/guest-ticket: %w", err)
	}
	return issued.Ticket, nil
}

// sessionEnd reads session_exp out of a BFF ticket's payload: v1, the
// payload as base64url JSON, the signature.
func sessionEnd(signed string) (time.Time, error) {
	parts := strings.Split(signed, ".")
	if len(parts) != 3 {
		return time.Time{}, errors.New("a ticket that is not three parts")
	}
	body, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, errors.New("a ticket whose payload is not base64url")
	}
	var payload struct {
		SessionExp int64 `json:"session_exp"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.SessionExp == 0 {
		return time.Time{}, errors.New("a ticket without session_exp")
	}
	return time.UnixMilli(payload.SessionExp), nil
}

// withoutURL drops the address from an error of the HTTP client: the address
// of a WebSocket carries its ticket, which no line of the harness writes.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Errorf("%s: %w", urlErr.Op, urlErr.Err)
	}
	return err
}

// dialRealtime opens a connection with the ticket. The address carries the
// ticket and is never part of an error.
func dialRealtime(ctx context.Context, wsURL, signed string, small bool) (*websocket.Conn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	dialer := &net.Dialer{}
	if small {
		dialer.Control = smallSocket
	}
	// A transport of its own for every connection: it is handed over to the
	// WebSocket and closed with it.
	client := &http.Client{Transport: &http.Transport{DialContext: dialer.DialContext}}
	conn, response, err := websocket.Dial(dialCtx, wsURL+"?ticket="+url.QueryEscape(signed), &websocket.DialOptions{HTTPClient: client})
	if response != nil && response.Body != nil {
		_ = response.Body.Close()
	}
	if err != nil {
		if response != nil {
			return nil, fmt.Errorf("the handshake was answered %d", response.StatusCode)
		}
		return nil, fmt.Errorf("dial realtime-service: %w", withoutURL(errors.Unwrap(err)))
	}
	conn.SetReadLimit(harness.MaxAnswerBytes)
	return conn, nil
}

// smallSocket gives the socket of the slow probe its small receive buffer
// and, on Linux, its small segments, before it connects. macOS refuses a
// segment set before the connection, and holds little without it.
func smallSocket(_, _ string, raw syscall.RawConn) error {
	var setErr error
	if err := raw.Control(func(fd uintptr) {
		setErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, smallReceiveBuffer)
		if setErr == nil && runtime.GOOS == "linux" {
			setErr = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_MAXSEG, probeSegment)
		}
	}); err != nil {
		return err
	}
	return setErr
}

func write(ctx context.Context, conn *websocket.Conn, text string) error {
	ctx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, []byte(text))
}

// readUntilClosed reads until the connection closes and returns its code;
// closed is false when it stays open for wait.
func readUntilClosed(ctx context.Context, conn *websocket.Conn, wait time.Duration) (websocket.StatusCode, bool) {
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	for {
		if _, _, err := conn.Read(ctx); err != nil {
			if ctx.Err() != nil {
				return 0, false
			}
			return websocket.CloseStatus(err), true
		}
	}
}

// readUntilQuiet reads until the connection closes, or no message comes for
// quiet, or limit passes.
func readUntilQuiet(ctx context.Context, conn *websocket.Conn, quiet, limit time.Duration) (websocket.StatusCode, bool) {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		readCtx, cancel := context.WithTimeout(ctx, quiet)
		_, _, err := conn.Read(readCtx)
		quietPassed := readCtx.Err() != nil
		cancel()
		if err == nil {
			continue
		}
		if quietPassed {
			return 0, false
		}
		return websocket.CloseStatus(err), true
	}
	return 0, false
}
