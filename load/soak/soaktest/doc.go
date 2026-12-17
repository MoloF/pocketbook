// Package soaktest holds the fixtures the soak's tests share: a budgets
// file with every budget set, the /metrics text of a process that is well,
// and the few helpers that read and write the stand. It imports no package
// of the soak, so every one of the soak's test packages may import it.
//
// Test support: nothing of it is built into the program.
package soaktest
