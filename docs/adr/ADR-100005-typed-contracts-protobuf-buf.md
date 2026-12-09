---
class: decision
id: ADR-100005
title: "Typed contracts: Protobuf and buf, fields are only added"
status: accepted
date: "2026-12-10"
scope: [events]
canon: MEC-CONTRACTS
supersedes: [ADR-100004]
---

# ADR-100005. Typed contracts: Protobuf and buf, fields are only added

## Context

Domain services never call each other: they exchange Kafka events, and gRPC reaches a service only from the BFF (RULE-NO-DOMAIN-CALLS). The owner of an event and its consumers are different services, so the shape of a message is what they have to agree on. The agreement also has to hold over time: Kafka keeps events on disk, and a projection is rebuilt by reading its compacted topic from the start (MEC-PROJECTIONS), so a message written under an old contract is read by code built from a new one.

RULE-TYPED-CONTRACTS therefore asks for two things: every event is described in `proto/` with types generated for both sides, and an incompatible change of a contract does not pass CI. MEC-CONTRACTS asks the same of the gRPC API. This record says how both are kept; the fields themselves are in the `.proto` files.

This record supersedes ADR-100004 and decides nothing new. ADR-100004 was written before DEC-100051 and DEC-100052; this record restates it with the order of the steps of `make proto`, the test of the barrier and the key of the CI cache as they are now.

## Decision

**Protobuf describes every contract; buf checks it and generates the code.** The gRPC API of `wallet-service` and `player-service` and the nine Kafka events are Protobuf files in `proto/`, one package `pocketbook.<domain>.v1` per domain (DEC-100043). `make proto`, which is also the CI step (DEC-100003), generates the code first, then runs `buf lint` under the `STANDARD` rules and `buf breaking` against the branch `main` under the `FILE` rules (DEC-100051). buf and the two Go plugins are pinned in the `Makefile` and installed into `./bin` like every other tool (DEC-100004).

**Fields are only added.** A field, a message, an enum value or a method may be added. Nothing is removed, renamed or given another type or number, and a number is never reused. For a pull request CI fetches `main` and compares the contracts with it (DEC-100030); a breaking change fails the job. A test in `make test`, `proto/breaking_test.go`, proves the barrier itself: it makes breaking changes in a copy of the contracts, one at a time, and expects buf to reject each and name the rule; it makes additions and expects buf to accept each; and it breaks every contract file in turn, so that no file can be taken out of the check unnoticed (DEC-100045, DEC-100052).

**An event is a message of its own and starts with the shared envelope** (DEC-100040): `event_id`, `entity_version`, `brand_id`, `occurred_at` (DEC-100044). The bytes of an event do not say which event they are; a Kafka header does. By the convention written in the comment of `Envelope`, the header is `event-type` and holds the full name of the message, such as `pocketbook.bet.v1.BetAccepted`. The sender has to set it: that is the work of the shared packages (RM-0004), and no code sets or reads it yet.

**The generated code is not kept in git: it is generated before a build** (DEC-100041). `gen/` is ignored. `make test`, `make lint` and `make proto` generate it before anything else, with one and the same step of the `Makefile` (DEC-100051). The generation empties `gen/` first, so the code there is always what the contracts say now.

## Rejected options

- **A wrapper message per topic with a `oneof` of its events.** The type would be readable from the bytes alone. But every new event edits the wrapper of its topic, the wrapper repeats the type the outbox table already keeps in a column, and a topic with one event carries a wrapper for nothing.
- **One envelope for all topics with the event inside as `google.protobuf.Any`.** A consumer gets opaque bytes and casts them by name: typing on both sides would rest on a type registry, not on the compiler.
- **Committing the generated code and failing CI when it is behind the contracts.** The project would build right after cloning. The price was several thousand generated lines in the pull request of this stage and a regeneration committed with every change of a contract. The owner chose a repository that holds the contracts only.
- **Remote plugins of the buf registry.** Every generation would need the network and a third-party service, against DEC-100004.
- **JSON without a schema.** Not weighed at this stage: canon fixed Protobuf before it (MEC-KAFKA). Without a schema there is nothing to generate for both sides and nothing for CI to compare.

## Consequences

- A fresh clone has no `gen/`. `make test` and `make lint` work there, because they generate first; `make proto` also needs a local branch `main`. Go and an editor generate nothing: a plain `go vet ./...` or `go test ./...` stops at the tests in `proto/`, which import the generated packages, and Go's advice to run `go get` is wrong there. The README says what to run.
- `go build ./...` works on a fresh clone only because no service imports the generated code yet. `make load` builds the service without generating; the stage that makes a service use the contracts adds the step there.
- A pull request shows the change of a contract, not the Go code it produces. There is no committed copy, so none can fall behind the contracts.
- CI runs the same three targets as before, `make lint`, `make test` and `make proto`; each of them generates the code itself. The key of its Go build cache follows `proto/` and `buf.gen.yaml` too, because `gen/` does not exist yet when the key is computed.
- `google.golang.org/grpc` is a direct dependency that only the generated code uses: `go mod tidy` is run only while `gen/` is there.
- The `FILE` rules also reject a rename, which keeps the bytes on the wire but breaks the generated code, and the move of a message to another file. The layout of `proto/` is final once it is merged; a contract that has to change incompatibly becomes a new package, `v2`, next to the old one.
- The comparison with `main` starts with the first pull request after this stage: until `main` has contracts the step is skipped, and the tester rehearses it in a temporary clone (DEC-100045).
- A message without the `event-type` header cannot be decoded. Nothing publishes before RM-0004, so no code exercises the convention yet.
- Amounts, odds and limits are decimal strings (DEC-100044). A test fails on a `float` or `double` field, and on an event field named like the personal data of `player-service`.
- Topics are not declared at this stage: the stand keeps auto-creation until the stage with the first sender (DEC-100042). The topic and the key of every event are written at its message.
