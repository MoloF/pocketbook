// Package moneyfloat turns decimals into binary floating-point numbers and
// back on purpose, once with every function of the decimal library that does
// so: seven calls. `make lint` runs the linter on the package and fails
// unless forbidigo rejects all seven.
//
// The go tool skips directories named testdata, so this package is never
// built, tested or linted together with the rest of the module.
package moneyfloat

import (
	"math/big"

	"github.com/shopspring/decimal"
)

var (
	_    = decimal.NewFromFloat(0.1)
	_    = decimal.NewFromFloat32(0.1)
	_    = decimal.NewFromFloatWithExponent(0.1, -2)
	_, _ = decimal.NewFromBigFloat(big.NewFloat(0.1))

	_, _ = decimal.Zero.Float64()
	_    = decimal.Zero.InexactFloat64()
	_    = decimal.Zero.BigFloat()
)
