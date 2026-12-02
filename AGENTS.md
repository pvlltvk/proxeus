# AGENTS.md

proxeus is one read-only PromQL endpoint over several Prometheus-compatible backends (Thanos, VictoriaMetrics,
Prometheus). It started as a hard fork of promxy. Series held by more than one backend are deduplicated, and
aggregations are pushed down to the backends. Nobody runs it in production yet: a breaking change needs release notes,
not a compatibility shim.

## Commands

```sh
make fmt imports   # gofmt -s and goimports; CI fails on any diff
make lint          # golangci-lint, config in .golangci.yml
make lint-new      # only issues new since origin/main
make test          # go test -race ./...
go test ./pkg/promclient ./pkg/proxystorage -run Allocs   # allocation baselines; skipped under -race, so not in CI
make test-upstream # Prometheus' own PromQL test files through proxeus, ~20 min
```

CI (`.github/workflows/go.yml`) runs fmt, imports, lint and test; `Test` gates merges to `main`. `Upstream PromQL
fixtures` does not gate, but let it finish when a change touches PromQL evaluation, pushdown or its exclusions.

## Layout

- `cmd/proxeus`: flags, config reload, the HTTP router and request middleware (query budget, partial response,
  query stats). `cmd/proxeus/ui`: JavaScript injected into the upstream Mantine UI.
- `pkg/config`: the config file. It is parsed with `yaml.UnmarshalStrict`, so unknown keys fail. Cross-field rules
  go in `ProxeusConfig.Validate`, which `ConfigFromBytes` calls, so `--check-config`, startup and reload reject the
  same configs.
- `pkg/servergroup`: one `server_groups[]` entry: discovery, its HTTP client, and one client chain per target.
- `pkg/promclient`: the `API` interface and its wrappers, `MultiAPI` fan-out (HA and partial response), and
  cross-group dedup.
- `pkg/proxystorage`: storage for the vendored PromQL engine, aggregation pushdown, and the overlap probe.
- `test/`: end-to-end and differential tests against fake backends.
- `deploy/k8s/helm-charts/proxeus`: the Helm chart. `docs/release-notes`: one file per tag.

PromQL comes from a patched Prometheus fork (`replace` in `go.mod`, `github.com/pvlltvk/proxeus-prometheus`), because
pushdown needs engine hooks that upstream lacks. Fork tags look like `v0.3NN.M-proxeus.N`: the module path has no
`/v3`, so `v3.x` tags do not resolve.

## Invariants

- **Client chain per target** (`servergroup.go`, innermost first):
  1. the raw client (v1 API, VM export, remote read);
  2. the per-target `timeout` (`timeoutAPI`);
  3. time-range filters and step alignment;
  4. `inject_matchers`;
  5. `AddLabelClient` (the group's `labels`);
  6. `metrics_relabel_configs`;
  7. `label_filter`.

  The order matters. A wrapper placed beneath `label_filter` also covers its background label syncs.
- **Group chain:** `MultiAPI` over the targets, then `QueryStatsAPI`, then `ignore_error` / `downgrade_error`. A caller
  that must tell a failed group from an empty one (the overlap probe) uses `QueryUnmasked`.
- **Skipped groups:** a wrapper that answers empty without asking the backend, because the group's labels or filter
  rule the request out, must call `markSkipped(ctx)`. A wrapper that forwards the call calls `markAsked(ctx)`. In
  partial-response mode a query fails when no group that was asked answered. An unmarked empty answer would count as
  the group's real one.
- **Dedup identity** is the series labels minus each group's `labels` keys minus `cross_group_dedup_ignore_labels`.
  The group listed first in `server_groups` wins. Pushed-down aggregations are unioned per group, not deduped.
- **Group identity:** with `cross_group_dedup`, server groups need unique, non-empty `labels`. Names must be unique
  in any case, default `sg-<n>` names included, because metrics are labelled by name.
- **Backend HTTP client:** `server_groups[].http_client` configures only proxeus → backend connections. The query
  transport is built by hand, so a new upstream `http_client` field must be wired or rejected in
  `pkg/servergroup/config.go` / `servergroup.go`.
- **Allocation baselines:** the no-stats query path has allocation-count tests (`*_allocs_test.go`). If a change moves a
  count, justify it in the test.
- **UI:** the UI is the upstream Mantine build, customized at runtime by `cmd/proxeus/ui/*.js`, never by patching its
  source. A new page goes into `PAGES` in `head.js`. Use Mantine CSS variables, not fixed colours, so dark mode works.

## Conventions

- Match the surrounding code. Comments explain why, not what.
- Commits: a short subject that says why, and a body only when the subject can't carry it. No AI attribution or
  session links in commits or PRs.
- Every PR goes through `main`. Merges use merge commits.

## Releases

1. In one PR, add `docs/release-notes/<tag>.md` (see `docs/release-notes/README.md`) and bump `version` and
   `appVersion` in `deploy/k8s/helm-charts/proxeus/Chart.yaml`.
2. Merge it, then put an annotated tag on the merge commit and push the tag.

`release.yml` builds the binaries, publishes the release with the notes, and pushes the chart to
`oci://ghcr.io/pvlltvk/charts`. `build.yml` builds the image. The chart push fails if `appVersion` differs from the
tag or if that chart version already exists.
