// Package chain starts the processes a run needs and stops them again: the
// services, the site's server and feed-simulator, each with the environment
// and the secrets it alone may see. It owns the feed chain — line-service,
// feed-simulator, their samples and the checks that close a run — and
// judges nothing: the numbers go to measure, the limits to verdict.
//
// Step 1 of a soak run (PRA-ENG-SOAK-SCENARIO).
package chain
