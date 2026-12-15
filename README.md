# manteion-go

<p align="center">
  <img src="docs/assets/manteion.png" alt="The Manteion oracle mascot" width="220">
</p>

manteion is the control plane of faults-lab, written in Go on Postgres. It stores rules, fault
specs and experiments, serves every atropos instance the desired-state document that instance
long-polls, runs experiment phases (freeze services, serve recordings back as replay sets, drive
load through zeus), and records a fidelity verdict for each frozen phase.

## Where it sits

faults-lab is five repositories:

- `atropos-go`: the Go SDK embedded in each service (fault injection, cache-box record and replay,
  OpenTelemetry), plus the `atroposd` sidecar and the `atropos-agent` node agent.
- `manteion-go`: this repository.
- `zeus-go`: the load generator. It runs k6 workflows and vegeta attacks when manteion asks.
- `service-beds`: the measured system, a Go port of Google's Online Boutique with atropos embedded.
- `manteion-ui`: the React operator console.

zeus sends load to the bed. Every atropos instance registers with manteion and then long-polls it
for its desired state. manteion never pushes rules: rules, fault configs, the freeze config and
replay sets reach an instance only through the document it polls. manteion calls zeus to start and
stop load, and dials an instance's address only to read its status and its cache-box fidelity
counters. The UI calls manteion's API.

## How an experiment runs

An experiment is an ordered list of phases. A recording phase (`persist_cache`) drives a workflow
through zeus while the atropos instances record their egress HTTP responses and send them to
manteion as NDJSON batches, accounted per `(experiment, phase)`. The phase ends with a drain
barrier: every expected instance has to flush and report its counts before the phase completes.

A phase with `frozen_services` turns that recording into an immutable replay-set artifact. The
frozen service's instances pull the artifact, verify it and commit it before any load starts.
While the phase runs, their egress is answered from the replay set, and a miss fails closed with a
counted synthetic 503. No live call is made in its place. When the phase completes, manteion pulls
each instance's per-phase counters and stores a verdict: `VALID`, `VALID_WITH_WARNINGS` or
`INVALID`. The verdict checks replay misses, an uncommitted preload, a degraded baseline
recording, missing telemetry and the recording's collision rate (a warning above 1%). An `INVALID`
verdict is stored and refuses nothing.

## Build and run

Requirements: Go 1.27.3 or newer (`go.mod`) and Postgres.

atropos-go is an ordinary dependency: `go.mod` requires `github.com/microfaults/atropos-go` at a
version, and the build fetches it like any other module. To build against a local checkout
instead, use a `go.work` file (it is git-ignored) whose `go` line is at least 1.27.3.

`internal/faultcatalog` validates fault parameters through atropos's `faultparams` package, so the
fault types the API accepts are those of the atropos version in `go.mod`. A test there fails when
atropos gains a fault type the catalog has no entry for, so moving the version can mean extending
the catalog in the same change.

The schema is at epoch 2. Migrations in `internal/db/migrations.go` are append-only, and `Migrate`
refuses a database whose history it does not recognize. Resetting means dropping the database.

The `Dockerfile` builds from the repository root: `docker build -t manteion:dev .`.

## Tests

```bash
make verify        # go build, gofmt -l (fails on output), go vet, go test
go test -race ./...
make integration   # MANTEION_INTEGRATION=1 MANTEION_TEST_DB=1 go test -count=1 -timeout 300s -p 1 ./...
```

Plain `go test ./...` passes while skipping every database-backed test, so a green run without
Postgres says little about the store, the orchestrator, the demo or most of the API handlers. The
database suites are gated by `MANTEION_INTEGRATION=1`; some tests in `internal/api`,
`internal/demo`, `internal/orchestrator` and `internal/store` also need `MANTEION_TEST_DB=1`.
`make integration` sets both.

The tests connect to `MANTEION_DATABASE_URL`, or to the compose database when it is unset. Keep
`-p 1`: the packages share one database, and each test's cleanup truncates every table.

`make openapi` regenerates `docs/swagger.yaml` and `docs/swagger.json` from the handler
annotations, and `make openapi-check` fails if the committed spec differs from the regenerated
one. Both need `swag` v2.0.0-rc6, built with the Go version in `go.mod` or newer, and python3 with
PyYAML; the Makefile header has the install notes.

## Continuous integration and releases

The workflows run on [Blacksmith](https://www.blacksmith.sh) runners.

| Workflow | Runs on | What it does |
|---|---|---|
| `ci.yml` | every pull request, every push to `develop` | the checks, on arm64 |
| `ci-x64.yml` | a pull request labelled `ci:x64`, or started by hand | the same checks, on x64 |
| `release.yml` | every push to `main` | the checks, an image, a tag and a GitHub release |

The checks live in `checks.yml`: `verify` (`make verify` and the version script's tests), `race`
(`go test -race`), `integration` (`make integration` against a `postgres:18-alpine` service
container), `openapi` (`make openapi-check`) and `image`, which builds the `Dockerfile` and pushes
nothing. `image` is skipped for pull requests from forks because it writes to a shared layer
cache. Actions are pinned by commit, and Dependabot proposes updates for them, for Go modules and
for the Dockerfile's base images.

A merge into `main` releases a version. The label on the merged pull request picks it:

| Label | Bump | Example |
|---|---|---|
| none | minor | `v0.3.1` to `v0.4.0` |
| `release:major` | major | `v0.3.1` to `v1.0.0` |
| `release:patch` | patch | `v0.3.1` to `v0.3.2` |
| `release:skip` | nothing is released | |

A release pushes `ghcr.io/microfaults/manteion-go` for linux/amd64, tagged with the version and
`latest` and labelled with the atropos-go version it was built with, then creates the git tag and
a GitHub release with generated notes. Use `release:major` when a change needs the database
dropped: `Migrate` refuses a history it does not recognize.

## Configuration

Everything is read from the environment in `cmd/manteion/main.go`.

| Variable | Default | Purpose |
|---|---|---|
| `MANTEION_ADDR` | `:9090` | Listen address of the operator API |
| `MANTEION_DATABASE_URL` | `postgres://manteion:manteion@localhost:5432/manteion?sslmode=disable` | Postgres DSN |
| `ZEUS_URL` | `http://archer:8080` | zeus base URL |
| `PROMETHEUS_URL` | `http://prometheus:9090` | Prometheus instant-query client |
| `MANTEION_LOKI_URL` | `http://loki:3100` | Loki base URL for OPA harness inputs |
| `CACHE_DIR` | `/var/cache/manteion` | NDJSON cache store root; must be writable |
| `CORS_ALLOWED_ORIGINS` | `*` | Value of `Access-Control-Allow-Origin` on the operator API |
| `MANTEION_CONVERGE_TIMEOUT` | `30s` | Convergence barrier: how long a phase entry or resume waits for every alive instance to observe its bump (and hold a frozen service's replay set committed) before failing; exit and drain wait as long and only log. Must be a positive duration of at most 1 h (start-up refuses anything else). The HTTP write timeout is 2 × this + `MANTEION_DRAIN_TIMEOUT` + 30 s, so a stop that waits out a drain barrier and an exit wait still gets its answer |
| `MANTEION_DRAIN_TIMEOUT` | `30s` | Drain-barrier wait before gap classification. Must be a positive duration of at most 1 h (start-up refuses anything else) |
| `MANTEION_POLL_INTERVAL` | `15s` | How often a running phase's poller asks zeus whether its runs and attacks have ended; the phase ends at the first tick after they have. It applies to every experiment, the demo's and operators' alike. Must be a positive duration of at most 1 m (start-up refuses anything else) |
| `MANTEION_ZEUS_DATASET_ID` | (none) | Fallback zeus dataset for phase workflows that name no dataset of their own |
| `MANTEION_ALLOW_DEGRADED_BASELINE` | `false` | Permit frozen phases over a degraded baseline recording |
| `MANTEION_POLICY_ENGINE` | `off` | `rego` (or `on`) starts the OPA harness; `threshold` starts the frozen PromQL loop; any other value starts no engine (an unknown one is logged). Demo mode refuses to start beside `rego`, `on` or `threshold` |
| `MANTEION_SDK_PURGE_ENABLED` | `false` | `true` purges instances that have been dead for more than 10 minutes |
| `MANTEION_DEMO` | `false` | `true` starts the public demo (`internal/demo`) on a second listener with its own seven routes |
| `MANTEION_DEMO_ADDR` | `:8090` | The demo listener's address, `host:port` with a numeric port |
| `MANTEION_DEMO_EDGE_SECRET` | (none) | Required in demo mode: what the edge sends in `X-Demo-Edge-Secret`. 32 to 512 printable ASCII characters, no whitespace; never logged |
| `MANTEION_DEMO_RUN_CAP` | `5m` | Demo mode: the watchdog from a run's pickup to its forced end, 30 s to 15 min |

## Packages

| Package | Role |
|---|---|
| `cmd/manteion` | The binary: configuration, wiring, start-up and shutdown order. |
| `internal/model` | Domain types and their `Validate()`. `enums.go` is the Go source of the Postgres enum labels; a test in `internal/store` pins the two together. |
| `internal/store` | Postgres repositories (pgx). Phase and experiment status changes are compare-and-set transitions here (`TransitionPhase`). |
| `internal/db` | Pool set-up and the append-only migrations. |
| `internal/orchestrator` | Runs phases. Entering a phase builds or re-reads the replay-set artifacts of a frozen phase, bumps the generation of each service the phase touches, waits for the fleet to converge, then starts the zeus runs and attacks and a poller. Finishing one runs the drain barrier for a recording phase, stops the load, pulls fidelity snapshots, stores the verdict and harvests results. Also here: phase pause and resume, admission (overlapping concurrent experiments are refused) and `Recover`, which reconciles in-flight state at start-up before the API listens. |
| `internal/cachestore` | NDJSON cache store: batch dedup, per-key accounting, collision stats, the drain-report ledger and the replay-set checksum. |
| `internal/desired` | Desired state. Keeps a generation per service (`service_generations`; a bump wakes held long-polls and SSE subscribers) and materializes each instance's document from the database: rules, active fault configs, the synthesized cache-box rule, `freeze_cfg` and `replay_set`, filtered by the instance's capabilities. |
| `internal/atrocontrol` | Fleet reader: instance status by service, fidelity pulls, and the live instances of a service. It pushes nothing. `stale` instances count as live; only `dead` ones are excluded. |
| `internal/atropos` | HTTP client for one instance's admin endpoints. Read-only: `GetRules`, `GetFault`, `GetCacheBoxStats`, `GetCacheBoxFidelity`. |
| `internal/zeus` | HTTP client for zeus. |
| `internal/ruleconv` | Compiles stored rules to the wire. The wire structs are imported from atropos-go, so a change of shape there fails this build. The orchestrator's own cache-box rule is synthesized for each running phase (`SynthesizeCacheBoxRule`) and never stored. |
| `internal/api` | The operator HTTP server, one handler file per group of routes. |
| `internal/faultcatalog` | Fault vocabulary and typed parameter validation, backed by atropos-go's `faultparams`. |
| `internal/opaharness` | OPA harness: Rego policies over Prometheus and Loki inputs that change rules through the rule repository (`MANTEION_POLICY_ENGINE=rego`). See `docs/opa-harness.md`. |
| `internal/policy` | The older PromQL threshold loop, frozen, reachable only as `MANTEION_POLICY_ENGINE=threshold`. |
| `internal/promql`, `internal/logql` | Prometheus and Loki query clients. |
| `internal/conditions` | Metric condition evaluation shared by the policy engine and the orchestrator. |
| `internal/id` | Mints entity ids of the form `{prefix}-{uuidv7}`. |
| `internal/demo` | Public demo mode; see "Demo mode". |
| `internal/testutil`, `internal/atropostest` | Test helpers: the test database, a fake zeus, and real atropos admin surfaces for tests. |
| `tools/expctl` | A Python driver that creates and runs an experiment from one YAML file. Its README and example configs were written for an earlier deployment and still name its hosts. |

## API

All operator routes are registered in `internal/api/server.go`, under `/api/v1` except the two
root health probes. There is no authentication on this listener.

| Group | Routes |
|---|---|
| Health | `/healthz`, `/readyz` (also under `/api/v1`), `/api/v1/status` |
| Rules | CRUD on `/rules` |
| Faults | CRUD on `/faults/specs`; create, read and delete on `/faults/compositions`; `/faults/catalog`; long-running fault configs on `/faults/configs` with `/{id}/fire` and `/{id}/cancel` |
| Workflows | CRUD on `/workflows`, plus `/{id}/validate` and `/{id}/runs`; `/catalog/endpoints` lists the routes registered instances have published |
| Experiments | CRUD on `/experiments`; `POST /{id}/start`, `/pause`, `/resume`, `/cancel`, `/stop`; `GET /{id}/results` |
| Phases | Under an experiment: create, read, update, delete, `/start`, `/stop`, `/results`. Flat: `GET /phases`, `/phases/{phaseId}`, `/phases/{phaseId}/faults`, and `POST /phases/{phaseId}/pause`, `/resume`, `/stop` |
| Policies | Threshold policies on `/policies`; OPA policies on `/opa/policies` with `/{id}/decisions` and `/{id}/evaluate` |
| SDK | `/sdk/register`, `/sdk/instances`, `/sdk/instances/{id}/kill-switch`, `/sdk/rules`, `/sdk/status`, `/sdk/init`, `/sdk/events`, `/sdk/cachebox/drain` |
| Cache | `/cache/ingest`, `/cache/entries`, `/cache/artifacts/{id}` |
| Zeus proxy | `/zeus/workflows`, `/zeus/runs` and `/zeus/datasets` pass through to zeus. Attacks are not proxied; the orchestrator manages them |

The OpenAPI spec in `docs/swagger.yaml` covers part of this: health, rules, fault specs,
compositions and the catalog, the SDK routes except the drain report, cache ingest and artifacts,
and the OPA policies. The experiment and phase handlers carry no swag annotations, and neither do
fault configs, workflows, the threshold policies, the zeus proxy or the demo routes. For those the
code is the reference.

A phase start or resume whose fleet does not converge answers 504 `not_converged`. Experiment
start answers 202.

### What an atropos instance uses

These contracts are shared with atropos-go, and the register, poll and status bodies are
atropos-go's own types.

- Register, `POST /api/v1/sdk/register`: instance identity, published routes, `host` and
  `capabilities`. The 201 response is `status` plus the materialized desired state (the same body
  a 200 poll carries), filtered by the advertised capabilities. Re-registering with other
  capabilities bumps the service's generation.
- Poll, `GET /api/v1/sdk/rules?service=&instance_id=&version=&wait=` with `If-None-Match`: records
  `version` (the generation the instance holds) as its `observed_generation`, then answers 200
  with the full desired state, or 304 when `If-None-Match` names the current ETag. In the body,
  `version` is the per-service generation and `etag` the content hash alone
  (`"<sha256[:16]>"`, never the generation), next to `rules`, `active_faults`, `freeze_cfg` and
  `replay_set`. Both answers carry `ETag` and `X-Atropos-Generation`. With `wait` (seconds, at
  most 60) the poll is held only when `version` is the current generation and the ETag matches,
  until the service's generation moves or the wait elapses, and is then re-materialized. A
  matching ETag with any other `version` is answered 304 at once with the current generation,
  which the instance adopts without re-applying. An `instance_id` manteion does not know
  (deregistered, purged, a database reset) is answered 404, on which the SDK registers again. A
  poll without `instance_id` gets the unfiltered document.
- Status, `POST /api/v1/sdk/status`: the instance's report after every apply and on each
  replay-set state change (`applied_generation`, `etag`, unsupported rules, errors, replay-set id
  and state). It is stored on the instance row as a full snapshot, except that a report never
  lowers `observed_generation`; the poll is its authoritative writer.
- Events, `GET /api/v1/sdk/events?service=`: server-sent `rules_changed` events with data
  `{"generation":G}` on every generation change. They nudge an instance to poll at once. The
  long-poll is the primary path.
- Ingest, `POST /api/v1/cache/ingest`: batches of recorded entries, accepted while the phase is
  running or draining and deduped on `(experiment, phase, instance, epoch, batch_seq)`. `epoch` is
  the instance's start time in unix nanoseconds, so a restarted instance, starting `batch_seq`
  over at 1, never collides with its previous process's batches. A body without `epoch` is
  epoch 0.
- Drain, `POST /api/v1/sdk/cachebox/drain`: an instance's report for one `(experiment, phase)`.
  The barrier compares the counts manteion received with the counts the SDK recorded, and falls
  back to a fidelity pull when a report is lost.
- Replay sets, `GET /api/v1/cache/artifacts/{id}` (also `HEAD` and `Range`): immutable NDJSON
  artifacts. The instance pulls one when the poll's `replay_set` names it, then stages, verifies
  and commits it and reports its state, which the convergence barrier reads.
- Kill switch, `POST /api/v1/sdk/instances/{id}/kill-switch`: disables every enabled rule of the
  instance's service (the whole service, not that one instance) and cancels its active fault
  configs, then bumps the generation once if it changed anything. It ends no phase: a running
  phase's synthesized cache-box rule, `freeze_cfg` and `replay_set` stay in the service's document
  until that phase stops.

Some changes alter a document without bumping the generation: a fault config's time-based expiry
(until the reaper's bump), a fault-spec edit, attaching or detaching a phase's rules, and deleting
a phase or an experiment. A poll that is not held sees them at once. A held poll sees them when
its wait ends.

## Demo mode

`MANTEION_DEMO=true` starts `internal/demo`: a queue of runs of a compiled-in scenario catalog,
one run at a time, each of three 40 s phases (`baseline`, `memory`, `cpu`). It serves seven routes
on a second listener (`MANTEION_DEMO_ADDR`) and nothing else. None of the operator API is
reachable there, and the demo routes are not on the operator listener. They are not in
`docs/swagger.*`; `internal/demo/contract.go` is the reference for their JSON. Every response
carries `Cache-Control: no-store` and, but for the event stream, is JSON; an error is
`{"error":<code>}`.

- Reads, 120 a minute per client: `GET /api/v1/demo/health`, `/state`, `/scenarios`,
  `/runs/recent`, `/runs/{id}`, `/runs/{id}/events` (server-sent events).
- `POST /api/v1/demo/runs` queues a run. It needs `X-Demo-Edge-Secret` (403 without it) and
  answers 201 `{"run_id","status","position"}`.
- `X-Demo-Client` is honoured only on a request that also carries a valid edge secret. Every other
  request counts as one shared client.
- `GET /scenarios` lists the catalog in order: each scenario's `id`, `title`, `description`,
  `default` (exactly one is), `workload` (`workflow`, `dataset`, `description`) and three
  `phases` (`name`, `duration_s`, and on a fault phase `fault`, `target`, `intensity`; never a
  fault parameter). The catalog is compiled into `internal/demo/scenarios.go`; no route, file or
  environment variable adds to it. A scenario id is never reused for a changed scenario: a run read
  back by id is shown with the catalog's current definition of that id.
- POST's body is optional JSON of at most 1 KiB; its `Content-Type` is not read. No body, a body
  of only whitespace, or `{}` runs the default scenario; `{"scenario":"<id>"}`, with `<id>` exactly
  a catalog id (case and spaces count), runs that one. Anything else is 400 `bad_request`, and
  queues nothing and counts nothing against the client: another key, the key twice, a value that
  is not a string (`null` included), an unknown or empty id, anything after the object, a body
  that is not JSON or not UTF-8, or one over 1 KiB.
- A run carries `scenario` (its id) and its three phases. A fault phase carries `fault` (`memory`
  or `cpu`), `target`, `intensity`, and, once it has completed, `measure` and `fault_observed`.
  `measure` is `{"metric","value","baseline"}`, from the target's own process metrics in
  Prometheus. For the memory phase it is resident memory in bytes (`target_memory_bytes`): the
  peak during the phase (`value`) and the lowest during the baseline phase (`baseline`), so a
  previous run's memory still being released during the baseline does not hide the rise. For the
  cpu phase it is CPU in cores (`target_cpu_cores`) over the phase and over the baseline phase.
  Each figure is read over its phase's own window, however late after the phase's end it is read
  (PromQL `offset`).
- `fault_observed` is true when the rise reaches a fixed threshold (6694502 bytes for memory,
  0.0503 cores for CPU), false when it does not, and null when either figure is missing (a failed
  or empty query, or a phase's end read more than 300 s after its time). A missing figure never
  fails the run. The figures are not stored: a run read after a restart shows them, and
  `fault_observed`, as null.
- The event stream's `sample` frames also carry the running phase's target's `target_cpu_cores`
  and `target_memory_bytes`.

## Deployment

The lab is a single-node k3s cluster. The manifests in `kubernetes-manifests/` (manteion and a
`postgres:17-alpine`, namespace `faults-lab`) are deployed only through service-beds'
`scripts/lab-up.sh`, which builds the image, loads it onto the node and sets its tag. A direct
`kubectl apply -k kubernetes-manifests` deploys an untagged image that cannot be pulled.

The manifest sets `MANTEION_ADDR=:8080`, which is why other repositories address manteion as
`manteion:8080`, and `MANTEION_POLL_INTERVAL=2s`. It also turns demo mode on and requires the
Secret `manteion-demo-edge`, which `lab-up.sh` creates first through service-beds'
`scripts/lab-demo-secret.sh`. Without the Secret the pod stays in `CreateContainerConfigError`.
`skaffold.yaml` is kept from an earlier deployment and is not a working deploy path.

Deploying a binary with a newer schema epoch over an old database requires dropping the
`manteion` database first; the binary migrates again at start-up.

## Further reading

- `AGENTS.md`: known gaps between what the code suggests and what it does (phase-level routes that
  bypass admission, what is lost on a restart, deletes that tear nothing down).
- `docs/long-running-faults.md`, `docs/opa-harness.md`, `docs/sdk-liveness.md`.
- `docs/decisions/`: the policy-engine freeze, the OPA harness, no multitenancy.
- `docs/plans/` holds executed plans, kept as history. `docs/2026-06-wiring-audit.md` and
  `docs/architecture-diagram.html` predate the pull-based protocol and still draw pushes.

manteion is the control plane described in Part II of the UCSC master's project report *Safe
Evolution and Interventional Fault Attribution in Microservice Meshes* (2026). The expctl configs
of the report's experiments are in `tools/expctl/examples/` (`exp12-dose`, `exp13-blackhole`).

Licensed under the [Apache License 2.0](LICENSE); see also `NOTICE`.
