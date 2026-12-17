package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/MoloF/pocketbook/internal/bff/access"
	"github.com/MoloF/pocketbook/internal/bff/catalog"
)

func (a *API) listEvents(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	events, err := a.catalog.Events(r.Context())
	if err != nil {
		a.logger.ErrorContext(r.Context(), "the catalog is not read", "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the catalog cannot be read now, try again")
		return
	}
	body := struct {
		Events []json.RawMessage `json:"events"`
	}{Events: make([]json.RawMessage, 0, len(events))}
	for _, event := range events {
		value, err := protoJSON.Marshal(event)
		if err != nil {
			writeProblem(w, http.StatusInternalServerError, codeInternal, "the answer could not be written")
			return
		}
		body.Events = append(body.Events, value)
	}
	writeJSON(w, http.StatusOK, body)
}

func (a *API) getEvent(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	id := r.PathValue("id")
	// Only an event's id makes a key of the catalog.
	if _, err := uuid.Parse(id); err != nil {
		writeProblem(w, http.StatusNotFound, codeNotFound, "no such event")
		return
	}
	event, err := a.catalog.Event(r.Context(), id)
	if err != nil {
		a.logger.ErrorContext(r.Context(), "the catalog is not read", "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the catalog cannot be read now, try again")
		return
	}
	if event == nil {
		writeProblem(w, http.StatusNotFound, codeNotFound, "no such event")
		return
	}
	writeProto(w, http.StatusOK, event)
}

// selectionNames answers the names of the query's selections for the bet
// history: up to catalog.MaxSelectionNames UUIDs, separated by commas, in
// one ids or in several. Every selection that has a name maps to it, and
// every match those name to its own; a selection without one is left out.
func (a *API) selectionNames(w http.ResponseWriter, r *http.Request, _ access.Identity) {
	ids, ok := selectionIDs(w, r)
	if !ok {
		return
	}
	selections, matches, err := a.catalog.Names(r.Context(), ids)
	if err != nil {
		a.logger.ErrorContext(r.Context(), "the names of the selections are not read", "error", err.Error())
		writeProblem(w, http.StatusServiceUnavailable, codeUnavailable, "the names cannot be read now, try again")
		return
	}
	body := struct {
		Selections map[string]json.RawMessage `json:"selections"`
		Events     map[string]json.RawMessage `json:"events"`
	}{}
	if body.Selections, err = marshalEach(selections); err == nil {
		body.Events, err = marshalEach(matches)
	}
	if err != nil {
		writeProblem(w, http.StatusInternalServerError, codeInternal, "the answer could not be written")
		return
	}
	writeJSON(w, http.StatusOK, body)
}

// selectionIDs reads the query's ids, each once, in the canonical form
// line-service writes its keys in; else it writes 400 and reports false.
func selectionIDs(w http.ResponseWriter, r *http.Request) ([]string, bool) {
	var ids []string
	for _, values := range r.URL.Query()["ids"] {
		for value := range strings.SplitSeq(values, ",") {
			id, err := uuid.Parse(value)
			if err != nil {
				writeProblem(w, http.StatusBadRequest, codeBadRequest, "ids are the ids of selections, UUIDs separated by commas")
				return nil, false
			}
			if !slices.Contains(ids, id.String()) {
				ids = append(ids, id.String())
			}
		}
	}
	switch {
	case len(ids) == 0:
		writeProblem(w, http.StatusBadRequest, codeBadRequest, "ids names no selection")
		return nil, false
	case len(ids) > catalog.MaxSelectionNames:
		writeProblem(w, http.StatusBadRequest, codeBadRequest,
			fmt.Sprintf("ids names %d selections, at most %d are answered at once", len(ids), catalog.MaxSelectionNames))
		return nil, false
	}
	return ids, true
}

// marshalEach writes each message in the contracts' JSON, under its id.
func marshalEach[M proto.Message](messages map[string]M) (map[string]json.RawMessage, error) {
	written := make(map[string]json.RawMessage, len(messages))
	for id, message := range messages {
		value, err := protoJSON.Marshal(message)
		if err != nil {
			return nil, err
		}
		written[id] = value
	}
	return written, nil
}
