package harness

import (
	"context"
	"fmt"
	"net/http"
)

// MaxAnswerBytes bounds every answer the harness reads, so that a service
// which answers without end cannot fill its memory.
const MaxAnswerBytes = 1 << 20

// NewClient returns the harness's HTTP client. A request and the reading of
// its response together may take HangAfter and no longer.
func NewClient() *http.Client {
	return &http.Client{
		// A transport of its own, so that the idle connections can be
		// closed when the run ends.
		Transport: &http.Transport{},
		Timeout:   HangAfter,
	}
}

// Answers returns nil when a GET of url is answered with 200.
func Answers(ctx context.Context, client *http.Client, url string) error {
	response, err := Get(ctx, client, url)
	if err != nil {
		return err
	}
	return response.Body.Close()
}

// Get returns the response to a GET of url if its status is 200. The
// caller closes the body.
func Get(ctx context.Context, client *http.Client, url string) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != http.StatusOK {
		_ = response.Body.Close()
		return nil, fmt.Errorf("GET %s: status %d", url, response.StatusCode)
	}
	return response, nil
}
