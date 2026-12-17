package standtest

import (
	"maps"
	"slices"
	"strings"
	"testing"
)

// startStand starts what cfg asks for and removes it when the test ends.
func startStand(t *testing.T, cfg Config) *Stand {
	t.Helper()
	stand, err := start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stand.terminate(); err != nil {
			t.Error(err)
		}
	})
	return stand
}

// The tests run on the stand's images.
func TestStand_images(t *testing.T) {
	compose := readCompose(t)

	tests := []struct {
		name  string
		image string
	}{
		{name: "postgres", image: PostgresImage},
		{name: "pgbouncer", image: PgBouncerImage},
		{name: "kafka", image: KafkaImage},
		{name: "redis", image: RedisImage},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := "    image: " + tt.image + "\n"
			if !strings.Contains(compose, want) {
				t.Errorf("%s has no line %q: the tests run on another %s image than the stand", composeFile, strings.TrimSpace(want), tt.name)
			}
		})
	}
}

// The tests' PostgreSQL starts with the stand's command: a server setting
// given to one and not the other fails here.
func TestPostgresCommand(t *testing.T) {
	ofTheStand, err := composeCommand(readCompose(t), "postgres")
	if err != nil {
		t.Fatalf("%s: %v", composeFile, err)
	}
	if !slices.Equal(ofTheStand, postgresCommand) {
		t.Errorf("the tests start PostgreSQL with %q, %s with %q", postgresCommand, composeFile, ofTheStand)
	}
}

// The tests' broker is configured as the stand's: a variable added to one
// and not the other fails here.
func TestKafkaEnvironment(t *testing.T) {
	// The stand's port is a compose variable.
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

// composeEnvironment returns a compose.yaml service's `environment:`. It
// reads the file as lines: the file is ours and keeps one `NAME: value` pair
// on a line, six spaces in.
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

// A stand that cannot be prepared fails the package, never skips its tests:
// Run prints the error and returns a failure. Here the repository's files
// are not where the package said.
func TestStart_missingFiles(t *testing.T) {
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

// The tests' containers give init.sh every role's password, as compose.yaml
// gives them to the stand's PostgreSQL. A role init.sh creates that is not
// listed here stops every test package's containers, and a listed role
// init.sh does not create would be a service the tests connect as and the
// stand lacks.
func TestStandRoles(t *testing.T) {
	script := readFile(t, initScriptFile)
	var created []string
	for _, role := range createRole.FindAllStringSubmatch(script, -1) {
		if logsIn.MatchString(role[2]) {
			created = append(created, role[1])
		}
	}
	slices.Sort(created)
	if !slices.Equal(created, standRoles) {
		t.Errorf("%s creates the roles %v that log in, the tests give passwords to %v", initScript, created, standRoles)
	}

	ofTheTests := (&postgresStand{}).roleEnvironment()
	for _, variable := range slices.Sorted(maps.Keys(ofTheTests)) {
		if !strings.Contains(script, "${"+variable+":?}") {
			t.Errorf("%s does not read %s, which the tests give it", initScript, variable)
		}
	}
	ofTheStand := composeEnvironment(t, readCompose(t), "postgres")
	for _, name := range []string{"POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"} {
		delete(ofTheStand, name)
	}
	if want, have := slices.Sorted(maps.Keys(ofTheTests)), slices.Sorted(maps.Keys(ofTheStand)); !slices.Equal(want, have) {
		t.Errorf("the PostgreSQL of the stand gets %v for init.sh, the one of the tests %v", have, want)
	}

	// A service without a role of its own is refused before any container
	// starts.
	stand, err := start(Config{RepoRoot: repoRoot, Postgres: &Postgres{Service: "nobody"}})
	if err == nil {
		_ = stand.terminate()
		t.Fatal("start returned no error for a service init.sh creates no role for")
	}
	if !strings.Contains(err.Error(), `creates no role "nobody"`) {
		t.Errorf("start = %v, want it to name the role init.sh does not create", err)
	}
}

// The tests' PgBouncer starts as compose.yaml starts the stand's: the same
// script, the same files where compose.yaml mounts them, the passwords in
// the same variables and the same stop signal. A change to one and not the
// other fails here.
func TestStartStandPgBouncer(t *testing.T) {
	compose := readCompose(t)
	_, service, found := strings.Cut(compose, "\n  pgbouncer:\n")
	if !found {
		t.Fatalf("%s has no service pgbouncer", composeFile)
	}
	service, _, _ = strings.Cut(service, "\n\n")
	for _, line := range []string{
		`    entrypoint: ["sh", "` + pgbouncerStartPath + `"]`,
		"    stop_signal: " + pgbouncerStopSignal,
		"      - ./pgbouncer/pgbouncer.ini:" + pgbouncerConfigPath + ":ro",
		"      - ./pgbouncer/pg_hba.conf:" + pgbouncerHBAPath + ":ro",
		"      - ./pgbouncer/start.sh:" + pgbouncerStartPath + ":ro",
	} {
		if !strings.Contains(service, line+"\n") {
			t.Errorf("the service pgbouncer of %s has no line %q: the tests start PgBouncer another way", composeFile, strings.TrimSpace(line))
		}
	}

	ofTheStand := slices.Sorted(maps.Keys(composeEnvironment(t, compose, "pgbouncer")))
	ofTheTests := slices.Sorted(maps.Keys((&postgresStand{service: "wallet"}).pgbouncerPasswords()))
	if !slices.Equal(ofTheStand, ofTheTests) {
		t.Errorf("start.sh gets %v on the stand and %v in the tests", ofTheStand, ofTheTests)
	}

	// PgBouncer reads the file start.sh writes, and the pg_hba.conf the tests
	// copy where compose.yaml mounts it.
	config := readFile(t, pgbouncerFile)
	if !strings.Contains(config, "\nauth_file = "+pgbouncerAuthFilePath+"\n") {
		t.Errorf("%s does not read its passwords from %s", pgbouncerFile, pgbouncerAuthFilePath)
	}
	if !strings.Contains(config, "\nauth_hba_file = "+pgbouncerHBAPath+"\n") {
		t.Errorf("%s does not read pg_hba.conf from %s", pgbouncerFile, pgbouncerHBAPath)
	}
	if script := readFile(t, "../../"+pgbouncerStart); !strings.Contains(script, "\nauth_file="+pgbouncerAuthFilePath+"\n") {
		t.Errorf("%s does not write the passwords to %s", pgbouncerStart, pgbouncerAuthFilePath)
	}
}

// The tests' configuration is the stand's plus one line, the alias * for
// the test databases; their pg_hba.conf is the stand's plus the line that
// lets the service's role into them.
func TestPgBouncerConfig_forTests(t *testing.T) {
	// The line is written out here, not taken from the code that adds it: a
	// weaker line, one that lets in every user or no password, fails.
	const testLine = "host all wallet all scram-sha-256\n"
	hbaOfTheTests, err := testHBA(repoRoot, "wallet")
	if err != nil {
		t.Fatal(err)
	}
	if hbaOfTheTests != readFile(t, pgbouncerHBAFile)+testLine {
		t.Errorf("pg_hba.conf of the tests is not the one of the stand with %q:\n%s", testLine, hbaOfTheTests)
	}

	ofTheStand := readFile(t, pgbouncerFile)
	ofTheTests, err := testConfig(repoRoot, TestDatabaseServerConns, testDatabaseClients)
	if err != nil {
		t.Fatal(err)
	}
	line := testAlias(TestDatabaseServerConns, testDatabaseClients) + "\n"
	if strings.Replace(ofTheTests, line, "", 1) != ofTheStand {
		t.Errorf("the configuration of the tests is not the one of the stand with %q", line)
	}
	// The alias has every limit a stand alias must have.
	ini, err := parsePgBouncerINI(ofTheTests)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"pool_size", "max_db_connections", "max_db_client_connections"} {
		if _, err := positive(ini.databases["*"], name); err != nil {
			t.Errorf("alias *: %v", err)
		}
	}
	if ini.databases["*"]["pool_mode"] != "transaction" || ini.databases["*"]["reserve_pool_size"] != "0" {
		t.Errorf("alias * = %v, want transaction mode and no reserve", ini.databases["*"])
	}
}
