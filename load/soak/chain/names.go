package chain

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/MoloF/pocketbook/load/soak/harness"
	"github.com/MoloF/pocketbook/load/soak/measure"
)

// The names a run's bet history is shown with, read back through BFF at the
// end the way the site's history asks for them. line-service writes them and
// BFF reads them, each under the key prefixes it knows itself: a slip in one
// of them passes every test of either service, and fails the run here.
const (
	// namesAtOnce is how many selections one request asks for: the most
	// GET /catalog/selections answers.
	namesAtOnce = 100
	// namesTries is how many times a request refused with 429 is sent, a
	// second apart. The requests carry no token, as a guest's page sends
	// them, so they fall under the per-address limit of the token-free
	// routes; a run's BFF has a high one, and a 429 is unlikely, not
	// impossible.
	namesTries = 3
)

// AskNames asks BFF for the names of the run's selections and counts the
// missing ones into the chain's outcome; a request that fails fails the run.
func (c *Run) AskNames(ctx context.Context, client *http.Client, bffURL string, logger *log.Logger) {
	_, records, _ := c.watch.Records()
	missing, asked, err := namesMissing(ctx, client, bffURL, records)
	if err != nil {
		c.failures = append(c.failures, fmt.Sprintf("the names of the run could not be read through BFF: %v", err))
		return
	}
	c.namesMissing = missing
	logger.Printf("BFF was asked the names of the %d selections of the run and of their matches: %d names missing", asked, missing)
}

// namesMissing asks BFF for the names of the selections the line published
// in the records, a hundred at a time. It counts a selection BFF leaves
// unnamed or names with another match, and a match of the run it leaves
// unnamed, and returns how many selections it asked for.
func namesMissing(ctx context.Context, client *http.Client, bffURL string, records []measure.LineRecord) (missing, asked int, err error) {
	matchOf := map[string]string{}
	for _, r := range records {
		if !r.Tombstone {
			matchOf[r.Selection] = r.Event
		}
	}
	selections := slices.Sorted(maps.Keys(matchOf))
	named, namedMatches := map[string]string{}, map[string]bool{}
	for from := 0; from < len(selections); from += namesAtOnce {
		answer, err := askForNames(ctx, client, bffURL, selections[from:min(from+namesAtOnce, len(selections))])
		if err != nil {
			return 0, 0, err
		}
		for id, name := range answer.Selections {
			named[id] = name.EventID
		}
		for id := range answer.Events {
			namedMatches[id] = true
		}
	}
	for _, id := range selections {
		if named[id] != matchOf[id] {
			missing++
		}
	}
	for _, match := range slices.Compact(slices.Sorted(maps.Values(matchOf))) {
		if !namedMatches[match] {
			missing++
		}
	}
	return missing, len(selections), nil
}

// namesAnswer is what GET /catalog/selections answers, as far as the
// harness reads it.
type namesAnswer struct {
	Selections map[string]struct {
		EventID string `json:"event_id"`
	} `json:"selections"`
	Events map[string]json.RawMessage `json:"events"`
}

// askForNames sends one GET /catalog/selections, again after a second when
// the per-address limit refuses it.
func askForNames(ctx context.Context, client *http.Client, bffURL string, ids []string) (namesAnswer, error) {
	target := bffURL + "/catalog/selections?ids=" + strings.Join(ids, ",")
	for try := 1; ; try++ {
		status, body, err := getOnce(ctx, client, target)
		switch {
		case err != nil:
			return namesAnswer{}, err
		case status == http.StatusTooManyRequests && try < namesTries:
			if !harness.Sleep(ctx, time.Second) {
				return namesAnswer{}, ctx.Err()
			}
			continue
		case status != http.StatusOK:
			return namesAnswer{}, fmt.Errorf("GET /catalog/selections of %d ids: status %d", len(ids), status)
		}
		var answer namesAnswer
		if err := json.Unmarshal(body, &answer); err != nil {
			return namesAnswer{}, fmt.Errorf("GET /catalog/selections answers no names: %w", err)
		}
		return answer, nil
	}
}

// getOnce sends one GET under harness.HangAfter and reads at most
// harness.MaxAnswerBytes of the answer.
func getOnce(ctx context.Context, client *http.Client, target string) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, harness.HangAfter)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, nil, err
	}
	response, err := client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, harness.MaxAnswerBytes))
	if err != nil {
		return 0, nil, err
	}
	return response.StatusCode, body, nil
}
