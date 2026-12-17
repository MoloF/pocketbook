package measure

// The external tests reach these through the names below: they build their
// samples with measuretest, which imports this package.
var (
	MeasureBFF            = measureBFF
	ErrPgBouncerRestarted = errPgBouncerRestarted
)
