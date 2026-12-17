// Package comments breaks each comment rule of .golangci.style.yml once, the
// package comment rule in the package undocumented below it.
package comments

// documented has a comment that ends without a period
func documented() {}

func Undocumented() {}
