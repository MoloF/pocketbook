package thresholds

// cognitiveInTest has cognitive complexity 31: seven nested loops add 1 to 7, the if 3.
func cognitiveInTest(n int) int {
	sum := 0
	for range n {
		for range n {
			if sum > n {
				sum--
			}
			for range n {
				for range n {
					for range n {
						for range n {
							for range n {
								sum++
							}
						}
					}
				}
			}
		}
	}
	return sum
}

// cyclomaticInTest has cyclomatic complexity 21: one path and twenty cases.
func cyclomaticInTest(n int) int {
	switch n {
	case 1:
		return 10
	case 2:
		return 20
	case 3:
		return 30
	case 4:
		return 40
	case 5:
		return 50
	case 6:
		return 60
	case 7:
		return 70
	case 8:
		return 80
	case 9:
		return 90
	case 10:
		return 100
	case 11:
		return 110
	case 12:
		return 120
	case 13:
		return 130
	case 14:
		return 140
	case 15:
		return 150
	case 16:
		return 160
	case 17:
		return 170
	case 18:
		return 180
	case 19:
		return 190
	case 20:
		return 200
	}
	return 0
}

// nestedInTest has an if of nesting complexity 3: its nested ifs add 1 and 2.
func nestedInTest(a, b, c bool) int {
	if a {
		if b {
			if c {
				return 3
			}
			return 2
		}
	}
	return 0
}

// unfinished has a comment that ends without a period
func unfinished() {}
