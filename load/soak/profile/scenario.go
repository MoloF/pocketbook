package profile

import "time"

// The scenario's players, the same in every profile.
const (
	// PlayerCount is a run's number of players.
	PlayerCount = 100
	// EraserCount is the number of players that erase themselves halfway
	// through the load. They hold no connection to realtime-service.
	EraserCount = 5
)

// The scenario's waits and probes at the end of a run.
const (
	// EventsDrain is how long the last bets' events are waited for once the
	// load has ended.
	EventsDrain = 30 * time.Second
	// ShutdownClients is how many clients realtime-service's stop closes
	// with 1001 at the end of a run.
	ShutdownClients = 20
)

// ScenarioCurrencies are the players' currencies, one each.
var ScenarioCurrencies = []string{"USD", "EUR", "USDT"}
