package measure

import (
	"context"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
)

// standContainer finds the id of a compose service's running container on
// the stand.
func standContainer(ctx context.Context, composeFile, envFile, service string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", "compose", "--env-file", envFile, "--file", composeFile, "ps", "--quiet", service).Output()
	if err != nil {
		return "", fmt.Errorf("find the container %s: %w", service, err)
	}
	id := strings.TrimSpace(string(out))
	if id == "" {
		return "", fmt.Errorf("the container %s is not running: run `make up`", service)
	}
	return id, nil
}

var memUsagePattern = regexp.MustCompile(`^\s*([0-9.]+)\s*(B|KiB|MiB|GiB|kB|MB|GB)\s*/`)

// parseMemUsage reads the memory in use of docker stats in bytes.
func parseMemUsage(text string) (float64, error) {
	match := memUsagePattern.FindStringSubmatch(text)
	if match == nil {
		return 0, fmt.Errorf("docker stats gave %q, not a memory in use", strings.TrimSpace(text))
	}
	value, err := strconv.ParseFloat(match[1], 64)
	if err != nil {
		return 0, err
	}
	unit := map[string]float64{"B": 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30, "kB": 1e3, "MB": 1e6, "GB": 1e9}[match[2]]
	return value * unit, nil
}
