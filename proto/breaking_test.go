package proto_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// bufPath is the buf that make installs, seen from the directory of this
// package: go test runs the tests of a package in its own directory.
const bufPath = "../bin/buf"

// bufReportedFindings is the exit code of `buf breaking` when it has findings
// to report. Code 1 means buf itself failed, which must never pass for a
// rejection. A contract that does not compile is a finding too, with the
// same code, so every case also names the rule it expects.
const bufReportedFindings = 100

// edit replaces one piece of text in a contract.
type edit struct {
	old string
	new string
}

// A breaking change of a contract is rejected. Every case copies the
// contracts twice, edits one copy and has buf compare it with the other
// under the rules of the repository's own buf.yaml, the way `make proto`
// compares a branch with main.
func TestBufRejectsBreakingChanges(t *testing.T) {
	tests := []struct {
		name string
		// file is the contract to edit, under proto/.
		file  string
		edits []edit
		// addFile is a contract the change brings with it, under proto/, and
		// addText is its text. A case edits a contract, adds one, or both.
		addFile string
		addText string

		wantCode int
		// wantRule is the buf rule that has to report the change.
		wantRule string
	}{
		{
			name: "a field is deleted",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{old: "  string stake = 5;\n", new: ""},
			},
			wantCode: bufReportedFindings,
			wantRule: "FIELD_NO_DELETE",
		},
		{
			name: "the type of a field changes",
			file: "pocketbook/bet/v1/bet.proto",
			edits: []edit{
				{old: "int64 result_version = 9;", new: "string result_version = 9;"},
			},
			wantCode: bufReportedFindings,
			wantRule: "FIELD_SAME_TYPE",
		},
		{
			// The bytes on the wire stay the same, the generated code does
			// not. buf.yaml asks for the FILE rules, which catch it; the
			// WIRE rules would let it through.
			name: "a field is renamed",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{old: "string held = 3;", new: "string on_hold = 3;"},
			},
			wantCode: bufReportedFindings,
			wantRule: "FIELD_SAME_NAME",
		},
		{
			name: "a method is deleted",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{old: "  rpc Deposit(DepositRequest) returns (DepositResponse);\n", new: ""},
			},
			wantCode: bufReportedFindings,
			wantRule: "RPC_NO_DELETE",
		},
		{
			// The method that returns the message goes with it: a contract
			// that names a missing message does not compile, and buf would
			// report that instead of the deletion.
			name: "a message is deleted",
			file: "pocketbook/player/v1/player_service.proto",
			edits: []edit{
				{old: "  rpc Erase(EraseRequest) returns (EraseResponse);\n", new: ""},
				{old: "message EraseResponse {\n  // The link of the player to its user, kept after the erasure, whose user\n  // DELETE /me removes; absent when none was recorded.\n  Login login = 1;\n}\n", new: ""},
			},
			wantCode: bufReportedFindings,
			wantRule: "MESSAGE_NO_DELETE",
		},
		{
			// Under the FILE rules a message stays in its file. The PACKAGE
			// rules would let the move through, so this case is the one that
			// tells the two sets apart by the exit code.
			name: "a message moves to another file",
			file: "pocketbook/player/v1/player_service.proto",
			edits: []edit{
				{old: "import \"pocketbook/player/v1/player.proto\";\n", new: "import \"pocketbook/player/v1/finish.proto\";\nimport \"pocketbook/player/v1/player.proto\";\n"},
				{old: "message FinishRegistrationResponse {}\n", new: ""},
			},
			addFile:  "pocketbook/player/v1/finish.proto",
			addText:  "syntax = \"proto3\";\n\npackage pocketbook.player.v1;\n\nmessage FinishRegistrationResponse {}\n",
			wantCode: bufReportedFindings,
			wantRule: "MESSAGE_NO_DELETE",
		},
		{
			// A file no other file refers to: the package of one that another
			// file uses, such as the events of the line with the status the
			// catalog names, would leave that one without its types, and buf
			// would stop at compiling it.
			name: "the package of a file changes",
			file: "pocketbook/feed/v1/events.proto",
			edits: []edit{
				{old: "package pocketbook.feed.v1;", new: "package pocketbook.feed.v2;"},
			},
			wantCode: bufReportedFindings,
			wantRule: "FILE_SAME_PACKAGE",
		},
		{
			// buf knows a field by its number: a new number is the old field
			// deleted and another one added.
			name: "the number of a field changes",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{old: "string amount = 4;", new: "string amount = 6;"},
			},
			wantCode: bufReportedFindings,
			wantRule: "FIELD_NO_DELETE",
		},
		{
			// Both fields are strings, so the bytes still parse: the money a
			// player can stake is read as the money on hold, and the other
			// way round. The WIRE rules would let it through.
			name: "two fields swap their numbers",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{old: "string available = 2;", new: "string available = 3;"},
				{old: "string held = 3;", new: "string held = 2;"},
			},
			wantCode: bufReportedFindings,
			wantRule: "FIELD_SAME_NAME",
		},
		{
			name: "a field leaves its oneof",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{
					old: "  oneof result {\n    PlaceBetAccepted accepted = 1;\n    PlaceBetRejected rejected = 2;\n  }\n",
					new: "  PlaceBetAccepted accepted = 1;\n  PlaceBetRejected rejected = 2;\n",
				},
			},
			wantCode: bufReportedFindings,
			wantRule: "FIELD_SAME_ONEOF",
		},
		{
			name: "a value of an enum is deleted",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{old: "  PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED = 6;\n", new: ""},
			},
			wantCode: bufReportedFindings,
			wantRule: "ENUM_VALUE_NO_DELETE",
		},
		{
			// The controls, from here to the end of the table: additions are
			// the changes the contracts allow, and buf has to accept each.
			name: "a field is added",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{old: "string held = 3;", new: "string held = 3;\n  string bonus = 4;"},
			},
			wantCode: 0,
		},
		{
			name: "a method is added",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{
					old: "  rpc Deposit(DepositRequest) returns (DepositResponse);\n",
					new: "  rpc Deposit(DepositRequest) returns (DepositResponse);\n  rpc Withdraw(WithdrawRequest) returns (WithdrawResponse);\n",
				},
				{old: "message DepositResponse {", new: "message WithdrawRequest {}\n\nmessage WithdrawResponse {}\n\nmessage DepositResponse {"},
			},
			wantCode: 0,
		},
		{
			name: "a message is added",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{old: "message DepositResponse {", new: "message Refund {\n  string amount = 1;\n}\n\nmessage DepositResponse {"},
			},
			wantCode: 0,
		},
		{
			name: "a value is added to an enum",
			file: "pocketbook/wallet/v1/wallet_service.proto",
			edits: []edit{
				{old: "  PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED = 6;\n", new: "  PLACE_BET_REJECTION_CODE_PLAYER_BLOCKED = 6;\n  PLACE_BET_REJECTION_CODE_EVENT_FINISHED = 7;\n"},
			},
			wantCode: 0,
		},
		{
			name:     "a contract file is added",
			addFile:  "pocketbook/added/v1/added.proto",
			addText:  "syntax = \"proto3\";\n\npackage pocketbook.added.v1;\n\nmessage Added {\n  string added_id = 1;\n}\n",
			wantCode: 0,
		},
	}

	buf := installedBuf(t)

	base := t.TempDir()
	copyContracts(t, base)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if len(tt.edits) == 0 && tt.addFile == "" {
				t.Fatal("the case changes no contract")
			}

			changed := t.TempDir()
			copyContracts(t, changed)
			if len(tt.edits) != 0 {
				applyEdits(t, changed, tt.file, tt.edits)
			}
			if tt.addFile != "" {
				addContract(t, changed, tt.addFile, tt.addText)
			}

			code, rules, output := runBufBreaking(t, buf, base, changed)

			if code != tt.wantCode {
				t.Fatalf("buf breaking exited with %d, want %d; its output:\n%s", code, tt.wantCode, output)
			}
			if tt.wantRule != "" && !slices.Contains(rules, tt.wantRule) {
				t.Errorf("buf breaking reported the rules %v, want %s among them; its output:\n%s", rules, tt.wantRule, output)
			}
			if tt.wantCode == 0 && len(rules) != 0 {
				t.Errorf("buf breaking exited with 0 and still reported the rules %v", rules)
			}
		})
	}
}

// No contract is out of the check. buf.yaml can take a file out of it
// (breaking.ignore), and the cases above would not notice: they edit the
// contracts of four packages and the fields of no event. Here every contract
// in turn gets a breaking change that compiles in any file, the option that
// moves its generated Go code to another package, and buf has to report it
// in each: in the events and the envelope too.
func TestBufChecksEveryContractFile(t *testing.T) {
	const (
		change   = "\noption go_package = \"example.com/changed\";\n"
		wantRule = "FILE_SAME_GO_PACKAGE"
	)

	buf := installedBuf(t)

	base := t.TempDir()
	copyContracts(t, base)

	files := contractPaths(t)
	if len(files) == 0 {
		t.Fatal("no contract was found")
	}
	for _, file := range files {
		t.Run(file, func(t *testing.T) {
			changed := t.TempDir()
			copyContracts(t, changed)
			appendToContract(t, changed, file, change)

			code, rules, output := runBufBreaking(t, buf, base, changed)

			if code != bufReportedFindings {
				t.Fatalf("buf breaking exited with %d, want %d; its output:\n%s", code, bufReportedFindings, output)
			}
			if !slices.Contains(rules, wantRule) {
				t.Errorf("buf breaking reported the rules %v, want %s among them; its output:\n%s", rules, wantRule, output)
			}
		})
	}
}

// installedBuf returns the absolute path of the buf that make installed, or
// fails the test: without buf nothing here is checked, so a missing buf must
// not pass for a skipped test.
func installedBuf(t *testing.T) string {
	t.Helper()

	buf, err := filepath.Abs(bufPath)
	if err != nil {
		t.Fatalf("resolve %s: %v", bufPath, err)
	}
	// Looking at the binary also tells go test that the result depends on
	// it: a cached result is not reused after buf was installed again.
	if _, err := os.Stat(buf); err != nil {
		t.Fatalf("buf is not installed in ./bin (%v): run `make test`, which installs the pinned version, not a plain `go test`", err)
	}
	return buf
}

// contractPaths returns every .proto file of the repository, as a path under
// proto/, the directory of this package.
func contractPaths(t *testing.T) []string {
	t.Helper()

	var paths []string
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && filepath.Ext(path) == ".proto" {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk the contracts: %v", err)
	}
	return paths
}

// copyContracts copies buf.yaml and every .proto file into dir, laid out as
// in the repository.
func copyContracts(t *testing.T, dir string) {
	t.Helper()

	copyFile(t, "../buf.yaml", filepath.Join(dir, "buf.yaml"))
	for _, path := range contractPaths(t) {
		copyFile(t, path, filepath.Join(dir, "proto", path))
	}
}

func copyFile(t *testing.T, from, to string) {
	t.Helper()

	data, err := os.ReadFile(from)
	if err != nil {
		t.Fatalf("read %s: %v", from, err)
	}
	if err := os.MkdirAll(filepath.Dir(to), 0o755); err != nil {
		t.Fatalf("create the directory of %s: %v", to, err)
	}
	if err := os.WriteFile(to, data, 0o644); err != nil {
		t.Fatalf("write %s: %v", to, err)
	}
}

// applyEdits rewrites one contract of the copy in dir. The text to replace
// has to occur exactly once: when a contract has changed since a case was
// written, the case must fail here and not pass or fail later for a reason
// of its own.
func applyEdits(t *testing.T, dir, file string, edits []edit) {
	t.Helper()

	path := filepath.Join(dir, "proto", file)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the copy of proto/%s: %v", file, err)
	}
	text := string(data)
	for _, e := range edits {
		if count := strings.Count(text, e.old); count != 1 {
			t.Fatalf("%q occurs %d times in proto/%s, want once: the contract has changed, update this case", e.old, count, file)
		}
		text = strings.Replace(text, e.old, e.new, 1)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// addContract writes a new contract into the copy in dir. The file must not
// be there yet: when the repository has got a contract with this name since
// a case was written, the case must fail here and not replace it.
func addContract(t *testing.T, dir, file, text string) {
	t.Helper()

	path := filepath.Join(dir, "proto", file)
	if _, err := os.Stat(path); err == nil {
		t.Fatalf("proto/%s is there already: the contracts have changed, update this case", file)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create the directory of %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// appendToContract adds text to the end of one contract of the copy in dir.
func appendToContract(t *testing.T, dir, file, text string) {
	t.Helper()

	path := filepath.Join(dir, "proto", file)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the copy of proto/%s: %v", file, err)
	}
	if err := os.WriteFile(path, append(data, text...), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// runBufBreaking compares the contracts in changed with those in base. It
// returns the exit code of buf, the rules it reported and everything it
// printed.
func runBufBreaking(t *testing.T, buf, base, changed string) (code int, rules []string, output string) {
	t.Helper()

	// The JSON format names the rule of every finding; the text format
	// prints only the message.
	cmd := exec.CommandContext(t.Context(), buf, "breaking", "--against", base, "--error-format=json")
	cmd.Dir = changed
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	output = stdout.String() + stderr.String()

	var exitErr *exec.ExitError
	switch {
	case err == nil:
		code = 0
	case errors.As(err, &exitErr):
		code = exitErr.ExitCode()
	default:
		t.Fatalf("run buf: %v", err)
	}

	// One finding per line. A line that is not a finding is left to the
	// caller, who prints the whole output when the exit code is wrong.
	for line := range strings.Lines(stdout.String()) {
		var finding struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal([]byte(line), &finding); err != nil || finding.Type == "" {
			continue
		}
		rules = append(rules, finding.Type)
	}
	return code, rules, output
}
