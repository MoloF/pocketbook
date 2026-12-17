package proto_test

import (
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	// The generated packages. They are not in the repository: `make test`
	// writes them into gen/ before it runs the tests. If the compiler stops
	// here because it cannot find them, the tests were started with a plain
	// `go test` in a tree where nothing has generated them yet: run
	// `make test`.
	//
	// Importing a generated package registers the descriptors of its
	// contracts, and the descriptors are what these tests read. A package
	// missing from this list is caught by TestEveryContractIsLinkedIntoTheTests.
	_ "github.com/MoloF/pocketbook/gen/pocketbook/bet/v1"
	_ "github.com/MoloF/pocketbook/gen/pocketbook/common/v1"
	_ "github.com/MoloF/pocketbook/gen/pocketbook/feed/v1"
	_ "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	_ "github.com/MoloF/pocketbook/gen/pocketbook/player/v1"
	_ "github.com/MoloF/pocketbook/gen/pocketbook/settlement/v1"
	_ "github.com/MoloF/pocketbook/gen/pocketbook/wallet/v1"

	// The library messages TestFloatsInsideLibraryMessages reads. A
	// descriptor is registered only when its package is linked into the test
	// binary, and of these three the contracts use the timestamp alone.
	_ "google.golang.org/protobuf/types/known/structpb"
	_ "google.golang.org/protobuf/types/known/timestamppb"
	_ "google.golang.org/protobuf/types/known/wrapperspb"
)

// generatedDir is where buf.gen.yaml puts the Go code, seen from the
// directory of this package.
const generatedDir = "../gen"

// contractPackagePrefix starts the package of every contract of the project.
// The registry of descriptors also holds the files of the libraries, such as
// google/protobuf/timestamp.proto, and this is how the tests tell them apart.
const contractPackagePrefix = "pocketbook."

// wantServices is the gRPC table of the contracts mechanism (MEC-CONTRACTS).
// The names in it are final.
var wantServices = []struct {
	service string
	methods []string
}{
	{
		service: "pocketbook.wallet.v1.WalletService",
		methods: []string{"PlaceBet", "GetBet", "ListBets", "VoidBet", "GetBalance", "Deposit", "GetBrand", "GetPublicBrand", "UpdateBrand", "SettleBetManually", "ListEntries", "ListBrands"},
	},
	{
		service: "pocketbook.player.v1.PlayerService",
		methods: []string{"Register", "RecordLogin", "FinishRegistration", "FindPlayer", "ListPlayers", "GetProfile", "SetLimits", "SubmitKyc", "Erase"},
	},
}

// wantEvents is the Kafka table of the same mechanism: the ten events, each
// after the topic it travels in.
var wantEvents = []string{
	// feed.odds
	"pocketbook.feed.v1.OddsReceived",
	// feed.results
	"pocketbook.feed.v1.ResultReported",
	// feed.events
	"pocketbook.feed.v1.EventDescribed",
	// line.odds
	"pocketbook.line.v1.LineUpdated",
	// player.events
	"pocketbook.player.v1.PlayerUpdated",
	// bet.events
	"pocketbook.bet.v1.BetAccepted",
	"pocketbook.bet.v1.BetSettlementApplied",
	"pocketbook.bet.v1.BetVoided",
	// wallet.events
	"pocketbook.wallet.v1.BalanceChanged",
	// settlement.events
	"pocketbook.settlement.v1.BetSettled",
}

// envelopeName is the message every event starts with.
const envelopeName = "pocketbook.common.v1.Envelope"

// wantEnvelopeFields are the fields of the envelope (MEC-CONTRACTS): the
// identifier a consumer skips a repeated event by, the version it applies a
// state by, the brand and the time.
var wantEnvelopeFields = []struct {
	name   string
	number protoreflect.FieldNumber
	kind   protoreflect.Kind
	// message is the full name of the type when the field is a message.
	message string
}{
	{name: "event_id", number: 1, kind: protoreflect.StringKind},
	{name: "entity_version", number: 2, kind: protoreflect.Int64Kind},
	{name: "brand_id", number: 3, kind: protoreflect.StringKind},
	{name: "occurred_at", number: 4, kind: protoreflect.MessageKind, message: "google.protobuf.Timestamp"},
}

// wantRequestFields are the two fields every gRPC request starts with: each
// call names the brand and the player it is made for (MEC-CONTRACTS).
var wantRequestFields = []struct {
	name   string
	number protoreflect.FieldNumber
}{
	{name: "brand_id", number: 1},
	{name: "player_id", number: 2},
}

// personalDataWords are the words personal data is named with. The first
// three stand for the fields of the gRPC API of player-service that carry it:
// full_name, email and document_number. The rest are the usual names of
// personal data the project does not keep yet. No event may have a field
// with one of these words in its name.
//
// The list is a tripwire for the obvious names, not a proof that an event is
// clean: a new field of an event is still reviewed by a person.
var personalDataWords = []string{
	"full_name", "email", "document",
	"first_name", "last_name", "surname", "phone", "birth", "address", "passport",
}

// The tests below see a contract only when its generated package is linked
// into the test binary. A .proto file whose package is not imported above
// would be a contract nothing here checks. So would a linked contract in a
// package outside pocketbook: contractFiles tells the contracts from the
// files of the libraries by their package.
func TestEveryContractIsLinkedIntoTheTests(t *testing.T) {
	err := filepath.WalkDir(".", func(file string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() || filepath.Ext(file) != ".proto" {
			return nil
		}
		name := filepath.ToSlash(file)
		descriptor, err := protoregistry.GlobalFiles.FindFileByPath(name)
		if err != nil {
			t.Errorf("%s: %v; start the tests with `make test`, which generates the code again, and import the generated package in contracts_test.go", name, err)
			return nil
		}
		if pkg := string(descriptor.Package()); !strings.HasPrefix(pkg, contractPackagePrefix) {
			t.Errorf("%s is in the package %s: the tests check only the packages that start with %q", name, pkg, contractPackagePrefix)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk the contracts: %v", err)
	}
}

// The gRPC code is generated as well as the messages: a contract with a
// service has, next to its .pb.go file, the _grpc.pb.go file that
// protoc-gen-go-grpc writes. The other tests read descriptors, and those
// come from the .pb.go files alone, so buf.gen.yaml could lose that plugin
// unnoticed until the first service that needs a client.
func TestGRPCCodeIsGeneratedForEveryService(t *testing.T) {
	checked := 0
	for _, file := range contractFiles(t) {
		if file.Services().Len() == 0 {
			continue
		}
		checked++
		name := strings.TrimSuffix(file.Path(), ".proto") + "_grpc.pb.go"
		if _, err := os.Stat(filepath.Join(generatedDir, filepath.FromSlash(name))); err != nil {
			t.Errorf("%s declares a service and has no generated gRPC code: %v", file.Path(), err)
		}
	}
	if checked == 0 {
		t.Fatal("no contract with a service was checked")
	}
}

// Every service and method of the table is in the contracts, and the
// contracts have no service or method the table does not name.
func TestServicesMatchTheContractsTable(t *testing.T) {
	got := map[string][]string{}
	for _, file := range contractFiles(t) {
		services := file.Services()
		for i := range services.Len() {
			service := services.Get(i)
			methods := service.Methods()
			names := make([]string, 0, methods.Len())
			for j := range methods.Len() {
				names = append(names, string(methods.Get(j).Name()))
			}
			got[string(service.FullName())] = names
		}
	}

	var wantNames []string
	for _, tt := range wantServices {
		wantNames = append(wantNames, tt.service)
		t.Run(tt.service, func(t *testing.T) {
			methods, ok := got[tt.service]
			if !ok {
				t.Fatalf("the contracts have no service %s", tt.service)
			}
			if missing := notIn(tt.methods, methods); len(missing) != 0 {
				t.Errorf("methods of the table that the contracts lack: %v", missing)
			}
			if extra := notIn(methods, tt.methods); len(extra) != 0 {
				t.Errorf("methods of the contracts that the table does not name: %v", extra)
			}
		})
	}

	gotNames := slices.Sorted(maps.Keys(got))
	if extra := notIn(gotNames, wantNames); len(extra) != 0 {
		t.Errorf("services of the contracts that the table does not name: %v", extra)
	}
}

// Every event of the table is a message of a file named events.proto and
// starts with the envelope, and these files declare no message the table
// does not name: an event cannot be added without a line here.
func TestEventsMatchTheContractsTable(t *testing.T) {
	var declared []string
	for _, file := range contractFiles(t) {
		if path.Base(file.Path()) != "events.proto" {
			continue
		}
		messages := file.Messages()
		for i := range messages.Len() {
			declared = append(declared, string(messages.Get(i).FullName()))
		}
	}
	if extra := notIn(declared, wantEvents); len(extra) != 0 {
		t.Errorf("messages of the events.proto files that the table does not name: %v", extra)
	}

	for _, name := range wantEvents {
		t.Run(name, func(t *testing.T) {
			event := findMessage(t, name)

			if file := event.ParentFile().Path(); path.Base(file) != "events.proto" {
				t.Errorf("declared in %s, want a file named events.proto", file)
			}

			fields := event.Fields()
			if fields.Len() == 0 {
				t.Fatal("the event has no fields")
			}
			first := fields.Get(0)
			isEnvelope := first.Number() == 1 &&
				first.Name() == "envelope" &&
				first.Cardinality() != protoreflect.Repeated &&
				first.Message() != nil &&
				first.Message().FullName() == envelopeName
			if !isEnvelope {
				t.Errorf("the first field is %s with the number %d, want one `%s envelope = 1`", first.Name(), first.Number(), envelopeName)
			}
		})
	}
}

// The envelope has the fields of the table and no other. The events only
// promise to start with it, so without this test the envelope itself could
// lose a field or change its type and every event would still pass.
func TestEnvelopeHasTheFieldsOfTheTable(t *testing.T) {
	fields := findMessage(t, envelopeName).Fields()

	var wantNames []string
	for _, tt := range wantEnvelopeFields {
		wantNames = append(wantNames, tt.name)
		t.Run(tt.name, func(t *testing.T) {
			field := fields.ByName(protoreflect.Name(tt.name))
			if field == nil {
				t.Fatalf("the envelope has no field %s", tt.name)
			}
			if field.Number() != tt.number {
				t.Errorf("the number is %d, want %d", field.Number(), tt.number)
			}
			if field.Cardinality() == protoreflect.Repeated {
				t.Error("the field is repeated, want one value")
			}
			if field.Kind() != tt.kind {
				t.Fatalf("the type is %s, want %s", field.Kind(), tt.kind)
			}
			if tt.message != "" && string(field.Message().FullName()) != tt.message {
				t.Errorf("the type is %s, want %s", field.Message().FullName(), tt.message)
			}
		})
	}

	gotNames := make([]string, 0, fields.Len())
	for i := range fields.Len() {
		gotNames = append(gotNames, string(fields.Get(i).Name()))
	}
	if extra := notIn(gotNames, wantNames); len(extra) != 0 {
		t.Errorf("fields of the envelope that the table does not name: %v", extra)
	}
}

// Only an event carries the envelope. TestEventsMatchTheContractsTable reads
// the files named events.proto; a message with the envelope in any other
// file would be an event the table does not know and no test here checks.
func TestOnlyEventsCarryTheEnvelope(t *testing.T) {
	checked := 0
	for _, file := range contractFiles(t) {
		forEachMessage(file.Messages(), func(message protoreflect.MessageDescriptor) {
			checked++
			if slices.Contains(wantEvents, string(message.FullName())) {
				return
			}
			fields := message.Fields()
			for i := range fields.Len() {
				field := fields.Get(i)
				if field.Message() != nil && field.Message().FullName() == envelopeName {
					t.Errorf("%s carries the envelope and is not an event of the table", field.FullName())
				}
			}
		})
	}
	if checked == 0 {
		t.Fatal("no message was checked")
	}
}

// The request of every method starts with the brand and the player the call
// is made for: the services filter by them and decide nothing else about
// access. The table of methods alone would let a request leave one out.
func TestEveryRequestNamesTheBrandAndThePlayer(t *testing.T) {
	for _, service := range wantServices {
		for _, method := range service.methods {
			t.Run(service.service+"."+method, func(t *testing.T) {
				request := findMethod(t, service.service, method).Input()
				for _, want := range wantRequestFields {
					field := request.Fields().ByName(protoreflect.Name(want.name))
					if field == nil {
						t.Errorf("%s has no field %s", request.FullName(), want.name)
						continue
					}
					isWanted := field.Number() == want.number &&
						field.Kind() == protoreflect.StringKind &&
						field.Cardinality() != protoreflect.Repeated
					if !isWanted {
						t.Errorf("%s is a %s with the number %d, want one `string %s = %d`", field.FullName(), field.Kind(), field.Number(), want.name, want.number)
					}
				}
			})
		}
	}
}

// Personal data lives in player-service only. The check follows the fields
// of an event into the messages they are made of, so a profile put inside an
// event is found as well.
func TestNoEventCarriesPersonalData(t *testing.T) {
	for _, name := range wantEvents {
		t.Run(name, func(t *testing.T) {
			event := findMessage(t, name)
			seen := map[protoreflect.FullName]bool{}
			forEachFieldDeep(event, seen, func(field protoreflect.FieldDescriptor) {
				for _, word := range personalDataWords {
					if strings.Contains(string(field.Name()), word) {
						t.Errorf("%s carries personal data: its name has %q in it", field.FullName(), word)
					}
				}
			})
		})
	}
}

// Money, odds and limits are decimal strings. A float in a contract would
// carry an amount the ledger cannot keep exactly.
//
// A float can also hide behind the type of a field: the library messages
// google.protobuf.DoubleValue, FloatValue and Value are messages with a float
// inside, and the kind of a field of such a type is "message". So a field
// whose type is a library message is followed into that message. A message
// of the project is not followed: the loop comes to it on its own, and the
// float would be reported once for every message that leads to it.
func TestNoFieldIsAFloat(t *testing.T) {
	checked := 0
	for _, file := range contractFiles(t) {
		forEachMessage(file.Messages(), func(message protoreflect.MessageDescriptor) {
			fields := message.Fields()
			for i := range fields.Len() {
				field := fields.Get(i)
				checked++
				if isFloat(field) {
					t.Errorf("%s is a %s: float and double are forbidden in the contracts", field.FullName(), field.Kind())
				}

				library := field.Message()
				if library == nil || strings.HasPrefix(string(library.ParentFile().Package()), contractPackagePrefix) {
					continue
				}
				for _, inner := range floatsInside(library) {
					t.Errorf("%s is a %s, which carries a %s in %s: float and double are forbidden in the contracts", field.FullName(), library.FullName(), inner.Kind(), inner.FullName())
				}
			}
		})
	}
	if checked == 0 {
		t.Fatal("no field was checked")
	}
}

// The walk TestNoFieldIsAFloat follows a library message with finds the float
// in the wrappers and in google.protobuf.Value, also when the value sits
// deeper, and finds none in the timestamp every envelope carries.
func TestFloatsInsideLibraryMessages(t *testing.T) {
	tests := []struct {
		message string
		// want are the full names of the float and double fields the walk
		// has to find; none when the message carries no float.
		want []string
	}{
		{message: "google.protobuf.DoubleValue", want: []string{"google.protobuf.DoubleValue.value"}},
		{message: "google.protobuf.FloatValue", want: []string{"google.protobuf.FloatValue.value"}},
		{message: "google.protobuf.Value", want: []string{"google.protobuf.Value.number_value"}},
		// Two and three messages deep: a struct is a map of values, a list
		// of values is one of the things a value can be.
		{message: "google.protobuf.Struct", want: []string{"google.protobuf.Value.number_value"}},
		{message: "google.protobuf.ListValue", want: []string{"google.protobuf.Value.number_value"}},
		{message: "google.protobuf.StringValue"},
		{message: "google.protobuf.Int64Value"},
		{message: "google.protobuf.Timestamp"},
	}
	for _, tt := range tests {
		t.Run(tt.message, func(t *testing.T) {
			var got []string
			for _, field := range floatsInside(findMessage(t, tt.message)) {
				got = append(got, string(field.FullName()))
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("the floats found are %v, want %v", got, tt.want)
			}
		})
	}
}

// contractFiles returns the contracts of the project that are linked into
// the test binary, in the order of their paths.
func contractFiles(t *testing.T) []protoreflect.FileDescriptor {
	t.Helper()

	var files []protoreflect.FileDescriptor
	protoregistry.GlobalFiles.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		if strings.HasPrefix(string(file.Package()), contractPackagePrefix) {
			files = append(files, file)
		}
		return true
	})
	if len(files) == 0 {
		t.Fatal("no contract is linked into the tests")
	}
	slices.SortFunc(files, func(a, b protoreflect.FileDescriptor) int {
		return strings.Compare(a.Path(), b.Path())
	})
	return files
}

// findMessage returns the message with the full name, or fails the test.
func findMessage(t *testing.T, name string) protoreflect.MessageDescriptor {
	t.Helper()

	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(name))
	if err != nil {
		t.Fatalf("the contracts have no message %s: %v", name, err)
	}
	message, ok := descriptor.(protoreflect.MessageDescriptor)
	if !ok {
		t.Fatalf("%s is not a message", name)
	}
	return message
}

// findMethod returns the method of the service, or fails the test.
func findMethod(t *testing.T, service, method string) protoreflect.MethodDescriptor {
	t.Helper()

	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(service))
	if err != nil {
		t.Fatalf("the contracts have no service %s: %v", service, err)
	}
	serviceDescriptor, ok := descriptor.(protoreflect.ServiceDescriptor)
	if !ok {
		t.Fatalf("%s is not a service", service)
	}
	methodDescriptor := serviceDescriptor.Methods().ByName(protoreflect.Name(method))
	if methodDescriptor == nil {
		t.Fatalf("the service %s has no method %s", service, method)
	}
	return methodDescriptor
}

// forEachMessage calls visit for every message and for the messages nested
// in it.
func forEachMessage(messages protoreflect.MessageDescriptors, visit func(protoreflect.MessageDescriptor)) {
	for i := range messages.Len() {
		message := messages.Get(i)
		visit(message)
		forEachMessage(message.Messages(), visit)
	}
}

// forEachFieldDeep calls visit for every field of the message and of the
// messages its fields are made of, however deep. seen keeps a message from
// being walked twice, which also ends the walk when messages refer to each
// other.
func forEachFieldDeep(message protoreflect.MessageDescriptor, seen map[protoreflect.FullName]bool, visit func(protoreflect.FieldDescriptor)) {
	if seen[message.FullName()] {
		return
	}
	seen[message.FullName()] = true

	fields := message.Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		visit(field)
		if field.Message() != nil {
			forEachFieldDeep(field.Message(), seen, visit)
		}
	}
}

// isFloat reports whether the field is a float or a double.
func isFloat(field protoreflect.FieldDescriptor) bool {
	kind := field.Kind()
	return kind == protoreflect.FloatKind || kind == protoreflect.DoubleKind
}

// floatsInside returns the float and double fields of the message and of the
// messages its fields are made of, however deep.
func floatsInside(message protoreflect.MessageDescriptor) []protoreflect.FieldDescriptor {
	var floats []protoreflect.FieldDescriptor
	seen := map[protoreflect.FullName]bool{}
	forEachFieldDeep(message, seen, func(field protoreflect.FieldDescriptor) {
		if isFloat(field) {
			floats = append(floats, field)
		}
	})
	return floats
}

// notIn returns the elements of a that b does not have.
func notIn(a, b []string) []string {
	var missing []string
	for _, element := range a {
		if !slices.Contains(b, element) {
			missing = append(missing, element)
		}
	}
	return missing
}
