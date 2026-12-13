package feedsim

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"

	commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	feedv1 "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
)

// namesFile is the data file of the scenario: the sports, and the leagues
// and teams a match is named with. Every name in it is made up.
//
//go:embed names.json
var namesFile []byte

// sports are the sports of the data file, read once. The file is part of
// the program, so a file that does not read stops every test of the
// package, as a template that does not parse would.
var sports = mustReadSports(namesFile)

// sport is a sport of the data file: how its matches are played and the
// leagues it has.
type sport struct {
	Name string `json:"sport"`
	// Periods is how many periods a match has, PeriodMinutes how long
	// each one is.
	Periods       int `json:"periods"`
	PeriodMinutes int `json:"period_minutes"`
	// MaxGoals is the most goals a match of the sport gets.
	MaxGoals int      `json:"max_goals"`
	Leagues  []league `json:"leagues"`
}

type league struct {
	Name  string   `json:"name"`
	Teams []string `json:"teams"`
}

func mustReadSports(data []byte) []sport {
	read, err := readSports(data)
	if err != nil {
		panic(fmt.Sprintf("feedsim: names.json: %v", err))
	}
	return read
}

// readSports reads the data file and checks what the scenario needs of it:
// a match has two teams of its league, and at least one period of at least
// one minute.
func readSports(data []byte) ([]sport, error) {
	var file struct {
		Sports []sport `json:"sports"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, err
	}
	if len(file.Sports) == 0 {
		return nil, errors.New("no sport")
	}
	for _, s := range file.Sports {
		switch {
		case s.Name == "":
			return nil, errors.New("a sport without a name")
		case s.Periods < 1 || s.PeriodMinutes < 1:
			return nil, fmt.Errorf("%s: a match needs a period of a minute at least", s.Name)
		case s.MaxGoals < 0:
			return nil, fmt.Errorf("%s: max_goals below zero", s.Name)
		case len(s.Leagues) == 0:
			return nil, fmt.Errorf("%s: no league", s.Name)
		}
		for _, l := range s.Leagues {
			if l.Name == "" {
				return nil, fmt.Errorf("%s: a league without a name", s.Name)
			}
			if teams := slices.Compact(slices.Sorted(slices.Values(l.Teams))); len(teams) < 2 || len(teams) != len(l.Teams) || slices.Contains(teams, "") {
				return nil, fmt.Errorf("%s, %s: a league needs two teams at least, each named once", s.Name, l.Name)
			}
		}
	}
	return file.Sports, nil
}

// story is how a match goes, drawn when the match comes into the feed: the
// names of the data file, the step it kicks off at, and its goals. The feed
// describes the match at the steps of changes, and once more at its end.
//
// A story is drawn from a stream of its own, so the odds and the results of
// a seed are those it had before the feed described its matches.
type story struct {
	sport      *sport
	league     string
	home, away string
	// kickoff is the step the match kicks off at; the match is played from
	// there to the end of the event, its periods in equal parts of that.
	kickoff, end int
	goals        []goal
	// changes are the steps the match is described at, in order: the step
	// it came into the feed, the kick-off, the start of every later period
	// and every goal. next is the first one not described yet.
	changes []int
	next    int
	// version is the entity_version of the last description, zero before
	// the first.
	version int64
}

// goal is a goal of a match: the step it falls at, and whose it is.
type goal struct {
	step int
	home bool
}

// newStory draws the story of a match that comes into the feed at the step
// created and ends at the step end. The first quarter of its life is the
// time before the kick-off; a life too short for that has no match played,
// and the match is only announced and finished.
func newStory(rng *rand.Rand, created, end int) *story {
	sp := &sports[rng.IntN(len(sports))]
	lg := sp.Leagues[rng.IntN(len(sp.Leagues))]
	home := rng.IntN(len(lg.Teams))
	// Another team of the league: one of the others, drawn uniformly.
	away := rng.IntN(len(lg.Teams) - 1)
	if away >= home {
		away++
	}
	st := &story{
		sport: sp, league: lg.Name, home: lg.Teams[home], away: lg.Teams[away],
		kickoff: created + max(1, (end-created)/4), end: end,
		changes: []int{created},
	}
	minutes := sp.Periods * sp.PeriodMinutes
	// Drawn whether the match is played or not, so that the stream of the
	// stories does not depend on the lives of the events.
	for range rng.IntN(sp.MaxGoals + 1) {
		minute := 1 + rng.IntN(max(1, minutes-1))
		st.goals = append(st.goals, goal{step: st.stepAt(minute), home: rng.IntN(2) == 0})
	}
	slices.SortStableFunc(st.goals, func(a, b goal) int { return a.step - b.step })
	if st.kickoff >= end {
		st.goals = nil
		return st
	}
	st.changes = append(st.changes, st.kickoff)
	for p := 2; p <= sp.Periods; p++ {
		st.changes = append(st.changes, st.kickoff+(p-1)*(end-st.kickoff)/sp.Periods)
	}
	for _, g := range st.goals {
		st.changes = append(st.changes, g.step)
	}
	slices.Sort(st.changes)
	// A change at the end is no change: the match is described as over
	// there.
	st.changes = slices.DeleteFunc(slices.Compact(st.changes), func(step int) bool { return step >= end })
	return st
}

// stepAt is the step a minute of the match falls at.
func (st *story) stepAt(minute int) int {
	return st.kickoff + minute*(st.end-st.kickoff)/(st.sport.Periods*st.sport.PeriodMinutes)
}

// due tells whether a change of the match falls at the step or before it
// and has not been described yet; it moves past every such change.
func (st *story) due(step int) bool {
	at := st.next
	for st.next < len(st.changes) && st.changes[st.next] <= step {
		st.next++
	}
	return st.next > at
}

// describe is the description of the match as it stands at the step. With
// finished, the match is over at that step: at its end, or cut short when
// the feed stops.
func (st *story) describe(event *liveEvent, step int, finished bool) *feedv1.EventDescribed {
	st.version++
	d := &feedv1.EventDescribed{
		// brand_id stays empty: the feed is one for all brands.
		Envelope: &commonv1.Envelope{EntityVersion: st.version},
		EventId:  event.id,
		Sport:    st.sport.Name,
		League:   st.league,
		HomeTeam: st.home,
		AwayTeam: st.away,
		State:    commonv1.EventState_EVENT_STATE_PREMATCH,
	}
	if step >= st.kickoff && st.kickoff < st.end {
		minutes := st.sport.Periods * st.sport.PeriodMinutes
		d.State = commonv1.EventState_EVENT_STATE_LIVE
		d.Minute = int32(min(minutes, (step-st.kickoff)*minutes/(st.end-st.kickoff)))
		d.Period = 1
		for p := 2; p <= st.sport.Periods; p++ {
			if step >= st.kickoff+(p-1)*(st.end-st.kickoff)/st.sport.Periods {
				d.Period = int32(p)
			}
		}
		// A period starts at its first minute, whatever the rounding of
		// the steps says.
		d.Minute = max(d.Minute, (d.Period-1)*int32(st.sport.PeriodMinutes))
		for _, g := range st.goals {
			switch {
			case g.step > step:
			case g.home:
				d.HomeScore++
			default:
				d.AwayScore++
			}
		}
	}
	if finished {
		d.State = commonv1.EventState_EVENT_STATE_FINISHED
	}
	for m, market := range event.markets {
		kind, parameter, selections := marketKind(m, len(market.selections))
		described := &feedv1.EventDescribed_Market{MarketId: market.id, Kind: kind, Parameter: parameter}
		for i, selection := range market.selections {
			described.Selections = append(described.Selections, &feedv1.EventDescribed_Selection{
				SelectionId: selection.id, Kind: selections[i].kind, Parameter: selections[i].parameter,
			})
		}
		d.Markets = append(d.Markets, described)
	}
	return d
}

// selectionKind is the kind of a selection and its own parameter.
type selectionKind struct {
	kind, parameter string
}

// The lines of the markets of two and of three selections, in the order the
// markets of a match take them.
var (
	totalLines     = []string{"2.5", "1.5", "3.5", "4.5"}
	handicapLines  = []string{"-1.5", "-0.5", "+0.5", "+1.5"}
	handicap3Lines = []string{"-1", "+1", "-2", "+2"}
)

// marketKind is the kind of the market m of a match whose markets have n
// selections, its parameter and the kinds of its selections. It is a
// function of the two numbers, so it takes nothing from the streams of the
// scenario:
//
//   - two selections: a total (over, under) and a handicap (home, away,
//     each with its side of the line), in turn;
//   - three: the result of the match (home, draw, away) first, then
//     handicaps of three outcomes;
//   - any other number: the exact number of goals, the last selection
//     standing for that many and more.
func marketKind(m, n int) (kind, parameter string, selections []selectionKind) {
	switch {
	case n == 2 && m%2 == 0:
		return "total", totalLines[(m/2)%len(totalLines)], []selectionKind{{kind: "over"}, {kind: "under"}}
	case n == 2:
		line := handicapLines[(m/2)%len(handicapLines)]
		return "handicap", line, []selectionKind{{kind: "home", parameter: line}, {kind: "away", parameter: negated(line)}}
	case n == 3 && m == 0:
		return "match_result", "", []selectionKind{{kind: "home"}, {kind: "draw"}, {kind: "away"}}
	case n == 3:
		return "handicap", handicap3Lines[(m-1)%len(handicap3Lines)], []selectionKind{{kind: "home"}, {kind: "draw"}, {kind: "away"}}
	}
	selections = make([]selectionKind, n)
	for i := range selections {
		selections[i] = selectionKind{kind: "goals", parameter: strconv.Itoa(i)}
	}
	selections[n-1].parameter += "+"
	return "exact_goals", "", selections
}

// negated is the other side of a line: "-1.5" for "+1.5" and back.
func negated(line string) string {
	if rest, found := strings.CutPrefix(line, "-"); found {
		return "+" + rest
	}
	return "-" + strings.TrimPrefix(line, "+")
}
