// Package profile reads the budgets file of the soak scenario: the profiles
// a run can be started with, how hard and how long each one loads the
// system, and the limits its outcome is held to. The package owns the
// file's shape and refuses a profile whose run could not be judged; it
// measures nothing and starts nothing.
//
// The profiles and their budgets are written down in PRA-ENG-SOAK-BUDGETS.
package profile
