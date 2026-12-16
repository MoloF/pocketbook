package main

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
)

// The names of the history of bets of a run, read back through BFF at the
// end the way the history of the site asks for them (DEC-100165,
// DEC-100174). line-service writes them and BFF reads them, each under the
// prefixes of the keys it knows itself: a slip in one of them would pass
// every test of either service, and fails the run here.
const (
	// namesAtOnce is how many selections one request asks for: the most
	// GET /catalog/selections answers.
	namesAtOnce = 100
	// namesTries is how many times a request refused with 429 is sent, a
	// second apart. The requests go without a token, as a guest's page sends
	// them, under the limit of the address of the routes without one; the
	// BFF of a run has a high one, and a 429 is unlikely, not impossible.
	namesTries = 3
)

// askNames asks BFF for the names of the selections of the run, and counts
// it in the outcome of the chain; a request that fails fails the run.
func (c *chainRun) askNames(ctx context.Context, client *http.Client, bffURL string, logger *log.Logger) {
	_, records, _ := c.watch.records()
	missing, asked, err := namesMissing(ctx, client, bffURL, records)
	if err != nil {
		c.failures = append(c.failures, fmt.Sprintf("the names of the run could not be read through BFF: %v", err))
		return
	}
	c.namesMissing = missing
	logger.Printf("BFF was asked the names of the %d selections of the run and of their matches: %d names missing", asked, missing)
}

// namesMissing asks BFF for the names of the selections the line published
// in the records, a hundred at a time, and counts the selections it gives
// no name of, or the name of another match, and the matches of the run it
// gives no name of. It returns how many selections it asked for.
func namesMissing(ctx context.Context, client *http.Client, bffURL string, records []lineRecord) (missing, asked int, err error) {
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
// the limit of the address refuses it.
func askForNames(ctx context.Context, client *http.Client, bffURL string, ids []string) (namesAnswer, error) {
	target := bffURL + "/catalog/selections?ids=" + strings.Join(ids, ",")
	for try := 1; ; try++ {
		status, body, err := getOnce(ctx, client, target)
		switch {
		case err != nil:
			return namesAnswer{}, err
		case status == http.StatusTooManyRequests && try < namesTries:
			if !sleep(ctx, time.Second) {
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

// getOnce sends one GET under hangAfter and reads at most maxAnswerBytes of
// the answer.
func getOnce(ctx context.Context, client *http.Client, target string) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, hangAfter)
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
	body, err := io.ReadAll(io.LimitReader(response.Body, maxAnswerBytes))
	if err != nil {
		return 0, nil, err
	}
	return response.StatusCode, body, nil
}
