package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/MoloF/pocketbook/load/soak/measure"
)

// scrapeStep is the step of every range query: the scrape interval of the
// Prometheus of the stand, so every sample it took is read.
const scrapeStep = 5 * time.Second

// prometheus reads the Prometheus of the stand through its HTTP API.
type prometheus struct {
	url    string
	client *http.Client
}

func newPrometheus(address string) prometheus {
	return prometheus{url: address, client: &http.Client{Timeout: 30 * time.Second}}
}

// series is one series of a query: its labels and its samples, each at its
// time since origin, the start of the load.
type series struct {
	labels map[string]string
	points []measure.Point
}

// apiAnswer is the answer of /api/v1/query and /api/v1/query_range.
type apiAnswer struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			// A range query gives values, an instant query value; each a
			// pair of a time in seconds and the number as a string.
			Values [][2]any `json:"values"`
			Value  [2]any   `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// queryRange runs the query over [from, to] at scrapeStep.
func (p prometheus) queryRange(ctx context.Context, query string, from, to, origin time.Time) ([]series, error) {
	params := url.Values{
		"query": {query},
		"start": {strconv.FormatInt(from.Unix(), 10)},
		"end":   {strconv.FormatInt(to.Unix(), 10)},
		"step":  {strconv.Itoa(int(scrapeStep.Seconds()))},
	}
	answer, err := p.get(ctx, "/api/v1/query_range", params)
	if err != nil {
		return nil, err
	}
	found := make([]series, 0, len(answer.Data.Result))
	for _, result := range answer.Data.Result {
		s := series{labels: result.Metric}
		for _, pair := range result.Values {
			at, value, err := sample(pair)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", query, err)
			}
			// A quantile of a moment without requests is NaN: no sample.
			if math.IsNaN(value) || math.IsInf(value, 0) {
				continue
			}
			s.points = append(s.points, measure.Point{At: at.Sub(origin), Value: value})
		}
		found = append(found, s)
	}
	return found, nil
}

// query runs the query at the moment at, a sample per series.
func (p prometheus) query(ctx context.Context, query string, at time.Time) ([]series, error) {
	answer, err := p.get(ctx, "/api/v1/query", url.Values{"query": {query}, "time": {strconv.FormatInt(at.Unix(), 10)}})
	if err != nil {
		return nil, err
	}
	found := make([]series, 0, len(answer.Data.Result))
	for _, result := range answer.Data.Result {
		_, value, err := sample(result.Value)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", query, err)
		}
		if math.IsNaN(value) || math.IsInf(value, 0) {
			continue
		}
		found = append(found, series{labels: result.Metric, points: []measure.Point{{Value: value}}})
	}
	return found, nil
}

func (p prometheus) get(ctx context.Context, path string, params url.Values) (apiAnswer, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url+path+"?"+params.Encode(), nil)
	if err != nil {
		return apiAnswer{}, err
	}
	response, err := p.client.Do(request)
	if err != nil {
		return apiAnswer{}, fmt.Errorf("query Prometheus: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	var answer apiAnswer
	if err := json.NewDecoder(response.Body).Decode(&answer); err != nil {
		return apiAnswer{}, fmt.Errorf("query Prometheus at %s: status %d, %w", path, response.StatusCode, err)
	}
	if answer.Status != "success" {
		return apiAnswer{}, fmt.Errorf("query Prometheus at %s, %s: %s", path, params.Get("query"), answer.Error)
	}
	return answer, nil
}

// sample reads a pair of the API: the time in seconds and the number.
func sample(pair [2]any) (time.Time, float64, error) {
	seconds, ok := pair[0].(float64)
	text, isText := pair[1].(string)
	if !ok || !isText {
		return time.Time{}, 0, fmt.Errorf("a sample %v is not a time and a number", pair)
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return time.Time{}, 0, fmt.Errorf("a sample %v: %w", pair, err)
	}
	return time.Unix(0, int64(seconds*float64(time.Second))), value, nil
}
