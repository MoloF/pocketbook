package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
)

// idempotencyKeyHeader names the key of a request that moves money: a
// repeat with the same key gets the first one's answer.
const idempotencyKeyHeader = "Idempotency-Key"

// readBody reads the request's JSON body into into, which must hold all of
// it: an unknown field, a value of another type or a second value is 400, a
// body over MaxBodyBytes 413. It reports whether the body was read; else the
// answer is written.
func (a *API) readBody(w http.ResponseWriter, r *http.Request, into any) bool {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(into)
	if err == nil && decoder.More() {
		err = errors.New("the body holds more than one value")
	}
	if err == nil {
		// The rest of the body, so that an oversized one is told apart.
		_, err = io.Copy(io.Discard, r.Body)
	}
	var tooLarge *http.MaxBytesError
	switch {
	case err == nil:
		return true
	case errors.As(err, &tooLarge):
		writeProblem(w, http.StatusRequestEntityTooLarge, codeTooLarge, fmt.Sprintf("the body is larger than %d bytes", a.cfg.MaxBodyBytes))
	default:
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "the body is not the JSON this route takes: "+err.Error())
	}
	return false
}

// pageSize reads page_size, empty for the service's default; else it
// writes 400 and reports false.
func pageSize(w http.ResponseWriter, value string) (int32, bool) {
	if value == "" {
		return 0, true
	}
	n, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "page_size is not a number")
		return 0, false
	}
	return int32(n), true
}
