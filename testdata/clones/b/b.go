// Package b holds a copy of package a's functions: dupl must find
// the clone across the two packages, exactly 150 units long.
package b

// stats counts the words, the lines without words and the longest line of
// text, in words.
func stats(lines []string) (words, empty, longest int) {
	for _, line := range lines {
		count := 0
		var inWord bool
		for _, r := range line {
			switch {
			case r == ' ' || r == '\t':
				inWord = false
			case !inWord:
				inWord = true
				count++
			}
		}
		if count == 0 {
			empty++
		}
		words += count
		if count > longest {
			longest = count
		}
	}
	return words, empty, longest
}

// share returns part of whole in percent, rounded down: zero of nothing, and
// at most a hundred.
func share(part, whole int) int {
	if whole == 0 {
		return 0
	}
	return min(part, whole) * 100 / whole
}

// widest returns the line of text with the most characters and its length;
// of two as wide, the first.
func widest(lines []string) (string, int) {
	best, width := "", 0
	for _, line := range lines {
		n := 0
		for range line {
			n++
		}
		if n > width {
			best, width = line, n
		}
	}
	return best, width
}
