package settle

import commonv1 "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"

// Outcome is a selection's result as the tables keep it: text, with the
// values listed here.
type Outcome string

// The outcomes of a selection.
const (
	OutcomeWin  Outcome = "win"
	OutcomeLose Outcome = "lose"
	OutcomeVoid Outcome = "void"
)

func outcomeOf(o commonv1.Outcome) (outcome Outcome, ok bool) {
	switch o {
	case commonv1.Outcome_OUTCOME_WIN:
		return OutcomeWin, true
	case commonv1.Outcome_OUTCOME_LOSE:
		return OutcomeLose, true
	case commonv1.Outcome_OUTCOME_VOID:
		return OutcomeVoid, true
	default:
		return "", false
	}
}

// Proto returns the outcome as the contracts carry it.
func (o Outcome) Proto() commonv1.Outcome {
	switch o {
	case OutcomeWin:
		return commonv1.Outcome_OUTCOME_WIN
	case OutcomeLose:
		return commonv1.Outcome_OUTCOME_LOSE
	case OutcomeVoid:
		return commonv1.Outcome_OUTCOME_VOID
	default:
		return commonv1.Outcome_OUTCOME_UNSPECIFIED
	}
}
