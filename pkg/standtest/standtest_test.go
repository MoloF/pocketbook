package standtest

import (
	"encoding/json"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
)

// composeFile is the stand of `make up`, from the directory of this package.
const composeFile = "../../deploy/compose/compose.yaml"

func readCompose(t *testing.T) string {
	t.Helper()
	compose, err := os.ReadFile(composeFile)
	if err != nil {
		t.Fatal(err)
	}
	return string(compose)
}

func TestImagesAreTheOnesOfTheStand(t *testing.T) {
	compose := readCompose(t)

	tests := []struct {
		name  string
		image string
	}{
		{name: "PostgreSQL", image: PostgresImage},
		{name: "Kafka", image: KafkaImage},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := "    image: " + tt.image + "\n"
			if !strings.Contains(compose, want) {
				t.Errorf("%s has no line %q: the tests run on another %s than the stand", composeFile, strings.TrimSpace(want), tt.name)
			}
		})
	}
}

// The PostgreSQL of the tests is started with the command of the stand: a
// server setting given to one and not to the other fails here.
func TestPostgresCommandIsTheOneOfTheStand(t *testing.T) {
	_, service, found := strings.Cut(readCompose(t), "\n  postgres:\n")
	if !found {
		t.Fatalf("%s has no service postgres", composeFile)
	}
	var ofTheStand []string
	for line := range strings.SplitSeq(service, "\n") {
		// The keys of the service are four spaces in. A line that is two
		// spaces in belongs to what follows the service.
		if len(line) > 2 && strings.HasPrefix(line, "  ") && line[2] != ' ' {
			break
		}
		command, isCommand := strings.CutPrefix(line, "    command: ")
		if !isCommand {
			continue
		}
		// The file writes the command as a list in brackets, which is JSON.
		if err := json.Unmarshal([]byte(command), &ofTheStand); err != nil {
			t.Fatalf("%s, command of postgres: cannot read %q: %v", composeFile, command, err)
		}
	}
	if !slices.Equal(ofTheStand, postgresCommand) {
		t.Errorf("the tests start PostgreSQL with %q, %s with %q", postgresCommand, composeFile, ofTheStand)
	}
}

// The broker of the tests is configured as the broker of the stand is: a
// variable added to one and not to the other fails here.
func TestKafkaEnvironmentIsTheOneOfTheStand(t *testing.T) {
	// The port of the stand is a variable of compose.
	const port = "${KAFKA_PORT:?}"

	ofTheStand := composeEnvironment(t, readCompose(t), "kafka")
	ofTheTests := kafkaEnvironment(port)

	for _, name := range slices.Sorted(maps.Keys(ofTheTests)) {
		value, found := ofTheStand[name]
		switch {
		case !found:
			t.Errorf("the tests set %s=%s, %s does not set it", name, ofTheTests[name], composeFile)
		case value != ofTheTests[name]:
			t.Errorf("%s = %q in the tests, %q in %s", name, ofTheTests[name], value, composeFile)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(ofTheStand)) {
		if _, found := ofTheTests[name]; !found {
			t.Errorf("%s sets %s=%s, the tests do not set it", composeFile, name, ofTheStand[name])
		}
	}
}

// composeEnvironment returns the `environment:` of one service of
// compose.yaml. It reads the file as lines: the file is ours and keeps one
// `NAME: value` pair on a line, six spaces in.
func composeEnvironment(t *testing.T, compose, service string) map[string]string {
	t.Helper()

	_, rest, found := strings.Cut(compose, "\n  "+service+":\n")
	if !found {
		t.Fatalf("%s has no service %s", composeFile, service)
	}
	_, rest, found = strings.Cut(rest, "\n    environment:\n")
	if !found {
		t.Fatalf("the service %s of %s has no environment", service, composeFile)
	}

	environment := map[string]string{}
	for line := range strings.SplitSeq(rest, "\n") {
		pair, isPair := strings.CutPrefix(line, "      ")
		if !isPair {
			// The next key of the service: the environment has ended.
			break
		}
		if strings.HasPrefix(strings.TrimSpace(pair), "#") {
			continue
		}
		name, value, isPair := strings.Cut(pair, ": ")
		if !isPair {
			t.Fatalf("%s, environment of %s: cannot read the line %q", composeFile, service, line)
		}
		environment[name] = strings.Trim(value, `"`)
	}
	if len(environment) == 0 {
		t.Fatalf("the environment of the service %s of %s is empty", service, composeFile)
	}
	return environment
}

// A stand that cannot be prepared is an error for the package, never a
// reason to skip its tests: Run prints the error and returns a failure. Here
// the stand cannot be prepared because the files of the repository are not
// where the package said they are.
func TestStandThatCannotBePreparedIsAnError(t *testing.T) {
	stand, err := start(Config{
		RepoRoot: t.TempDir(),
		Postgres: &Postgres{Service: "wallet"},
	})
	if err == nil {
		_ = stand.terminate()
		t.Fatal("start returned no error for a repository without the files of the stand")
	}
	if stand != nil {
		t.Errorf("start returned a stand together with the error %v", err)
	}
	if !strings.Contains(err.Error(), initScript) {
		t.Errorf("the error does not name the file that is missing, %s: %v", initScript, err)
	}
}
