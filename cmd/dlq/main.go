package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/MoloF/pocketbook/pkg/kafkax"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// errUsage is a call of the command it cannot run: the flags say why.
var errUsage = errors.New("usage")

const usage = `usage:
  dlq list -topic <topic>.dlq [-brokers host:port,...] [-timeout 30s]
  dlq replay -topic <topic>.dlq (-partition P -offset O | -all) [-brokers host:port,...] [-timeout 30s]`

// run runs the command with its arguments, the program name left out, and
// returns the exit code.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	// What a replay has sent is printed also when it failed after that.
	var out strings.Builder
	err := dispatch(ctx, args, &out, stderr)
	if _, writeErr := io.WriteString(stdout, out.String()); writeErr != nil && err == nil {
		err = fmt.Errorf("write the output: %w", writeErr)
	}
	switch {
	case errors.Is(err, errUsage):
		say(stderr, usage+"\n")
		return 2
	case err != nil:
		say(stderr, "dlq: "+err.Error()+"\n")
		return 1
	}
	return 0
}

// say writes to stderr; when that fails there is nowhere left to say so.
func say(stderr io.Writer, line string) {
	_, _ = io.WriteString(stderr, line)
}

// account is who the command signs in to Kafka as: no one. It reaches the
// broker of the compose stand, which speaks PLAINTEXT; the broker of the
// kind stand takes no connection from the host.
var account = kafkax.SASL{}

// options are the flags both commands take.
type options struct {
	topic   string
	brokers string
	timeout time.Duration
}

func (o *options) register(flags *flag.FlagSet) {
	flags.StringVar(&o.topic, "topic", "", "the dead-letter topic, a name that ends in .dlq")
	flags.StringVar(&o.brokers, "brokers", "localhost:9092", "the addresses of Kafka, separated by commas")
	flags.DurationVar(&o.timeout, "timeout", 30*time.Second, "the time the command has for Kafka")
}

// parse reads the flags and refuses an argument that is no flag, and a
// flag left empty.
func (o *options) parse(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil || flags.NArg() > 0 {
		return errUsage
	}
	if o.topic == "" || o.brokers == "" || o.timeout <= 0 {
		return errUsage
	}
	return nil
}

func dispatch(ctx context.Context, args []string, stdout *strings.Builder, stderr io.Writer) error {
	if len(args) == 0 {
		return errUsage
	}
	flags := flag.NewFlagSet("dlq "+args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	var o options
	o.register(flags)

	switch args[0] {
	case "list":
		return list(ctx, flags, &o, args[1:], stdout)
	case "replay":
		return replay(ctx, flags, &o, args[1:], stdout)
	}
	return errUsage
}

func list(ctx context.Context, flags *flag.FlagSet, o *options, args []string, stdout *strings.Builder) error {
	if err := o.parse(flags, args); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	letters, err := kafkax.ListDeadLetters(ctx, strings.Split(o.brokers, ","), account, o.topic)
	if err != nil {
		return err
	}
	for _, letter := range letters {
		stdout.WriteString(describe(letter) + "\n")
	}
	stdout.WriteString(strconv.Itoa(len(letters)) + " messages in " + o.topic + "\n")
	return nil
}

func replay(ctx context.Context, flags *flag.FlagSet, o *options, args []string, stdout *strings.Builder) error {
	all := flags.Bool("all", false, "send every message of the topic back")
	partition := flags.Int("partition", -1, "the partition of the message to send back")
	offset := flags.Int64("offset", -1, "the offset of the message to send back")
	if err := o.parse(flags, args); err != nil {
		return err
	}
	// Either every message or one place, never both and never half a place.
	place := *partition >= 0 || *offset >= 0
	if *all == place || (!*all && (*partition < 0 || *offset < 0)) || *partition > math.MaxInt32 {
		return errUsage
	}
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	sent, err := kafkax.Replay(ctx, strings.Split(o.brokers, ","), account, o.topic,
		kafkax.ReplaySelection{All: *all, Partition: int32(*partition), Offset: *offset})
	source := strings.TrimSuffix(o.topic, kafkax.DLQSuffix)
	for _, letter := range sent {
		stdout.WriteString("sent to " + source + ": " + describe(letter) + "\n")
	}
	if err != nil {
		return err
	}
	stdout.WriteString(strconv.Itoa(len(sent)) + " messages sent to " + source + "\n")
	return nil
}

// describe is a message's line: its place, key and type and the headers it
// got on the way in. The reason is quoted: it is free text.
func describe(l kafkax.DeadLetter) string {
	return fmt.Sprintf("partition=%d offset=%d key=%q event-type=%s dlq-group=%s source=%s/%s dlq-reason=%q",
		l.Partition, l.Offset, l.Key, l.EventType, l.Group, l.SourcePartition, l.SourceOffset, l.Reason)
}
