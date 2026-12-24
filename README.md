# This repository

> Replace this file with a description of what this component is and does.

This is a **component repository** of a qits project. It was created blank and attached to its
project's wrapper repository as a submodule, at `components/<component>/<repository>` — the
directory says which component it belongs to, and its name tells a reader the role it plays
(`-service`, `-daemon`, `-frontend`, `-app`, `-cli`, `-oci`, `-javalib`/`-jslib`). The name decides
nothing: what kind of component it is is stated in `.config/qits/repository.yml`
(`repository: { archetype: DAEMON }`) or when it is created.

The wrapper is the project: a repository that is not one of its `.gitmodules` entries is not part of
the project, and reconciling the wrapper is what puts a stray one back.

## Files

- `.config/qits/repository.yml` — this repository's qits configuration: its actions and bootstrap
  chain. It is read in-container per workspace from your branch's checkout, so editing it is an
  ordinary commit.
- `.gitignore` — build output and local state, per language. Add yours as the component grows.

## The API

`docs/openapi.yml` is its source. `internal/apigen`, the types, the enums and the routes, is
generated from it, and `internal/server/api.go` answers the operations (qits-4859). After an edit:

    go run qits.wohlben.eu/qits-integrations-golib/openapigen generate

Commit the result. The release refuses stale code, and any route registered by hand that
`openapigen.yaml` does not name with a reason.

## Workspaces

A record belongs to a workspace when its resource has the attribute `qits.workspace.id` or
`qits.workspace.program`, whatever its value. It is stored under `_workspace/<project slug>/<repository name>/ws-<id>`, beside the
project's id. `telemetry.WorkspaceSource` makes both, from

| resource attribute     | value                                          |
|------------------------|------------------------------------------------|
| `qits.project.id`      | the project's UUID; it decides who may read    |
| `qits.project.slug`    | the project's slug                             |
| `qits.repository.name` | the repository's name                          |
| `qits.workspace.id`    | `ws-<id>`                                      |

A slug or name is 1 to 128 of `A-Z a-z 0-9 . _ : @ + -`. When one of the four is missing or has
another form, the record goes to the source `_workspace`, which belongs to no project. A workspace
whose records name two projects keeps its source, but belongs to no project from then on.
`qits.repository.id` means nothing here.

With `qits.workspace.program` = `true` as well (the string or the boolean, nothing else), a program in
the workspace sent the record, through the relay in the workspace's daemon. Such records go to
`_workspace/<project slug>/<repository name>/ws-<id>/programs`, a source with its own limits and its
own 24 hours, so that a flood of theirs displaces nothing of the daemon's. The same callers read both.
The daemon sets the attribute: this keeps accidents apart, not an attacker inside the workspace.

Who may send them (`internal/server/ingest.go`), on all three OTLP routes:

| Sender | Result |
|---|---|
| token with `qits:agent` whose claims `workspace` (`<project slug>/<repository name>/ws-<id>`) and `project` (UUID) are usable | taken; the token's four attributes replace the sender's |
| token with `qits:agent` without them, such as an agent's own | 403 |
| anyone else, for a resource with `qits.workspace.id` or `qits.workspace.program` | that resource is refused, the rest is taken; the answer is an OTLP partial success |
| anyone else, with another token or none | taken |
| invalid or expired token | 401 |

`QITS_OBSERVABILITY_WORKSPACE_INGEST` (default `true`) lets workspaces send. With `false` they get
403; nothing else depends on it.

"Anyone else" is taken whatever name it writes, for now. A later release takes only this
(`internal/server/permit.go`; the environment is `QITS_ENVIRONMENT`):

| Token | May write as |
|---|---|
| none, or not valid | nothing |
| a service client with the subject `<environment>-<name>` | `<name>`, also when `service.name` is missing |
| that of `qits-landing`, with the header `X-Qits-Telemetry-Source: browser` | `qits-landing-browser` only |
| that of `qits-system-go` | its own name, and any other for metrics that all start with `container.memory.` |
| `qits:target-runner` with `context_kind` `target-runner` | `qits-target-<context_id>`, and `qits-system-runner` when `qits.system.runner.id` is the `context_id` |
| any other, such as a person's | nothing |

Until then this service only reports what it would refuse. The counter `qits.telemetry.sender.refusals`
has one for each resource, or for a whole request without any, with `reason` (`unsigned`,
`no_sender_role`, `foreign_name`), `signal` and `source`: the key of the source, `none` without a
resource, or `other` after the first 30 sources of a process. A WARN says the same at most once a
minute.

A workspace has limits of its own; its programs have the same once more, each source for itself:

- 1 MiB per request, packed and unpacked; above it 413.
- 1000 logs and spans a minute together, WARN and ERROR included. The rest is dropped and counted as
  shed. Each process counts for itself and in memory: two replicas take up to twice as much, and a
  restart begins a new minute. An entry for its source in `QITS_OBSERVABILITY_SHED_OVERRIDES` replaces
  the number.
- No metrics. They are dropped with a partial success, not a 403, on which a sender pauses its logs too.
- Nothing of it goes to the upstream collector (`OTEL_EXPORTER_OTLP_ENDPOINT`). A body that cannot be
  read here still goes there as it came.

A refusal is logged at most once a minute, without saying which workspace's it was.

Who reads a workspace's records (`internal/desk`, the rule of agent sessions):

- `qits:admin`, `qits:admin-agent` and `qits:system`: every workspace, also those of no known project.
- the delivery desk of the project with the slug `qits`: those of every project. The slug of the project
  in the token's claim is asked of qits-projects once and then kept; until it has answered, that desk
  reads its own project only.
- everyone else: those of the project in the `project` claim of the token; without it, none.

To everyone else a workspace does not exist: its name gets the answer of an unknown one, and no list,
count or sum has it. Every read takes a `telemetry.Scope`, and `internal/server/scope_test.go` asks
every operation of `docs/openapi.yml`; a new one must be added there.

A search and the live stream give a workspace's records only when the source is named, or for a
filter group with a condition on the resource key `qits.workspace.id`. `repositoryId` and
`workspaceId` find a workspace by the names above, and never its programs: name their source. A
condition on `qits.workspace.id` finds both.

Workspaces have no error issues, no metric rules and no row in the memory table, and this service's own
logs and metrics call each of them `_workspace`.
