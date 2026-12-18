// Package measure reads what a soak run did: it scrapes every process's
// /metrics, keeps the samples, and turns them into the numbers the budgets
// are written in.
//
// It sends no load and judges nothing against a budget. The only programs it
// runs are footprint(1), for a process's memory on macOS, and docker, for
// the stand's containers. Every number follows from the samples and from the
// records the harness read off Kafka, so a report can be checked without a
// stand: memory and goroutines grow by a Theil-Sen slope over the run's last
// two thirds, and the goroutines' slope is taken of their floor, every
// sample lowered to the lowest of the last three; peaks are over all of it.
//
// Step 3 of a soak run (PRA-STAB-SOAK, PRA-STAB-SLOPE).
package measure
