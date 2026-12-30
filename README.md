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

Who may send them, on all three OTLP routes, with the gate and without it (`internal/server/ingest.go`
and `permit.go`; the environment is `QITS_ENVIRONMENT`):

| Token | May write |
|---|---|
| none, or an invalid or expired one | nothing: 401 |
| a service client's with the subject `<environment>-<name>` | `<name>`; a resource without `service.name` gets it |
| that of `qits-landing`, with the header `X-Qits-Telemetry-Source: browser` | `qits-landing-browser` only |
| that of `nodes-control` | its own name, and any other in metrics that all start with `container.memory.` or are `container.cpu.time` or `container.disk.io` |
| that of `qits-system-go` | its own name, and any other in metrics that all start with `container.memory.` |
| `qits:target-runner` with `context_kind` `target-runner` | `qits-target-<context_id>`, and `qits-system-runner` when `qits.system.runner.id` is the `context_id` |
| `qits:agent` whose claims `workspace` (`<project slug>/<repository name>/ws-<id>`) and `project` (UUID) are usable | that workspace; the token's four attributes replace the sender's |
| `qits:agent` whose claim `workspace` is usable and that has no claim `project` (absent, null or blank) | the same; the project's UUID is asked of qits-projects by the slug |
| `qits:agent` with anything else, such as an agent's own | nothing: 403 |
| any other, such as a person's or a release step's | nothing: 403 |

While qits-idp cannot be asked about a token, the answer is 503.

The UUID by the slug comes from the project list, which is kept for a minute, and longer while
qits-projects does not answer. A slug that is not in it is asked for again, at most once a minute; when
qits-projects does not know it, the answer is 403. While it cannot be asked, a slug never seen gets 503:
a sender tries that again, and pauses for ten minutes on a 403. A project keeps its slug when it is
renamed.

**What containers use** (nodes-146, `internal/usage`). `nodes-control` reads memory, processor and disk of every container on
every node, and sends them once a minute with whose each is (`qits.owner.kind` and `qits.owner.id`: a deployment, a
workspace, a release, something else, or unknown). `GET /observability/api/memory/containers` (`qits observe containers`)
has them by owner and summed by owner, version of a deployment, node and all. A container without a reading for 5 minutes
has `ended` only when its node reported without it since; while the node is away too it is `silent`, in no sum but counted
beside it. `measuredAt` is null while no node reports at all. There is one row per container, gone a day after its last reading;
none of it is a series of the metrics.

`qits-system-go` measures the deployments' containers too, until it is retired. Only the readings of one of the two reach
the daily memory table, the metrics and the rules, so that nobody adds both up: `QITS_OBSERVABILITY_MEMORY_FROM` is
`nodes-control` (the default) or `qits-system-go`. The table is by container, so a change in the middle of a day counts
nothing twice. Going back to `qits-system-go` works as long as qits-system runs.

While it is `qits-system-go`, a log line once an hour says how the two agree (`internal/usage/compare.go`): "compared the
memory of containers". All its counts but `containers` are of differences, over the time that both have measured a
container, and `most` names the five that differ most. A difference of size counts above 1 MiB and 2 %. Change the setting
when the line has had a day without `missing`, `not read any more`, `without a figure` and `anon lower`. A WARN "nothing
arrives from nodes-control" means that there is nothing to compare, and the setting has to stay. `kills higher` can be
right: nodes-control goes on counting when the same container starts again, qits-system begins anew.

A resource that the token may not write is refused and the rest is taken; the answer is an OTLP partial
success that says what the token may write. So is one with `qits.workspace.id` or
`qits.workspace.program` from anyone but a workspace. What is refused is not stored or shown live, opens
no error issue, and does not go upstream.

The counter `qits.telemetry.sender.refusals` has one for each request or resource refused by this table,
those of `qits:agent` and of `qits.workspace.*` excepted, with `reason` (`unsigned`, `no_sender_role`,
`foreign_name`), `signal` and `source`: the key of the source, `none` for a whole request, or `other`
after the first 30 sources of a process. A WARN says the same at most once a minute. With the gate in
front, a request without a valid token gets its 401 there and is not counted.

`QITS_OBSERVABILITY_WORKSPACE_INGEST` (default `true`) lets workspaces send. With `false` they get
403; nothing else depends on it.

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
- the platform's delivery desk: those of every project. It is the desk of the project with the slug
  `qits`: the slug of the project in the token's claim is asked of qits-projects once and then kept; until
  it has answered, that desk reads its own project only. A desk whose token has no `project` claim and the
  `context_kind` `desk-delivery` is the platform's too, and qits-projects is not asked (qits-5426).
- an agent whose token has no `project` claim: those of every project (qits-5427). It has `qits:agent`, no
  desk role, and the `context_kind` `workspace`, `workspace-admin`, `project-agent`, `named-agent`,
  `refinement` or `desk-session`; its `agent` and `agent_id` do not differ.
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
