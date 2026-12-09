---
class: decision
id: ADR-100002
title: "Language: English in code, commit messages, ADRs, runbooks and README; Russian in the spec"
status: accepted
date: "2026-12-09"
scope: [docs]
canon: RULE-ENGLISH-IN-CODE
---

# ADR-100002. Language: English in code, commit messages, ADRs, runbooks and README; Russian in the spec

## Context

Two natural languages meet in this repository. The spec, the plan and the owner's decisions are written in Russian: the owner chose that when the project was set up (DEC-0001). Go, its standard library, the libraries and the output of the tools are English. Without a rule the language of a comment, a commit message or a document would be decided file by file.

This record is about natural language only. The programming language is Go (MEC-REPOSITORY).

## Decision

Every kind of text has one language (RULE-ENGLISH-IN-CODE, PRA-ENG-LANGUAGE).

- **English:** code and its comments, commit messages, ADRs in `docs/adr/`, runbooks in `docs/runbooks/` and `README.md`.
- **Russian:** the spec in `docs/spec/`, the stages in `docs/features/`, the decision records in `docs/records/`, and `CLAUDE.md`.
- **No Russian text outside `docs/` and `CLAUDE.md`.** That settles every file the two lists do not name: configuration, the `Makefile`, CI workflows, Terraform, load scenarios.

## Rejected options

- **The spec in English too.** Considered when the project was set up; the owner chose Russian for the spec (DEC-0001).
- **Russian in comments, commit messages or the README.** Excluded by the fixed decision "Language" of MEC-ARCH-RULES. Identifiers, library names and tool output stay English whatever the comments say, so the code would be read in two languages at once.

## Consequences

- `docs/` holds both languages, split by directory: `spec/`, `features/` and `records/` are Russian, `adr/` and `runbooks/` are English. An ADR is therefore English while the canon section it names is Russian.
- The two halves cite each other by ID. IDs are Latin whatever the language around them.
- A decision is written in one of two forms: the owner's answer to a queue item becomes a Russian `DEC` record, an architecture decision becomes an English ADR.
- Known gap. Two things tied to SpecEngine do not fit the rule as written. `specengine.toml`, which lies outside `docs/`, carries Russian titles for the hub's flows, columns, workspaces and modules, and three Russian comment lines. The commits SpecEngine writes when the owner confirms a queue item have an English subject, and their body quotes the title of the confirmed record, which is Russian for a `DEC` record. This record does not rule on either.
