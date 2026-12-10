# PD Agent Guide

## Tests

- From root, run `./scripts/gotest.sh ./pkg/foo -run '^TestBar$' -count=1`, or
  `make gotest GOTEST_ARGS='./pkg/foo -run ^TestBar$ -count=1'` (auto-installs `failpoint-ctl`;
  direct calls need `make install-test-tools`).
- `client/`, `tools/`, and `tests/integrations/` use `make -C <module> gotest` with
  `GOTEST_ARGS='./... -run ^TestFoo$ -count=1'`.
- For `testify/suite`, use `-v -run '^TestCheckerTestSuite$/^TestAPI$'`.
- Runtime `failpoint.Enable` affects later calls at the injection site. Pair it with
  `defer failpoint.Disable`.
- After rewriting sources with `make failpoint-enable`, run `make failpoint-disable` before
  editing or committing.

## Build and lint

- `make check` runs tidy, gofmt, golangci-lint, modernize, leakcheck, promtool, errors.toml sync.
- For offline Make builds, `DASHBOARD=0` skips `dashboard-ui` and disables CGO by default.
  Pass `-tags without_dashboard` to direct `go build` or `go test`.
- Make builds use `NEXT_GEN=1` for next-gen and `WITH_RACE=1` for race. For targeted tests, use
  `-tags nextgen,without_dashboard` and `-race` in `GOTEST_ARGS` for `make gotest` or as
  `./scripts/gotest.sh` arguments.
- Build with `SWAGGER=1 make build`. After editing `@Router`, run `make swagger-spec`.
- After editing `pkg/response/region.go`, run `make generate-easyjson`.

## Workflows

- `.agents/skills/` covers `create-issue`, `create-pr`, and `fix-cherry-pick-pr`.
- GitHub Actions validates PRs with `.github/workflows/check-pr-template.yaml`.

## Engineering constraints

- Preserve etcd keys, JSON schemas, HTTP status codes and error bodies (`apiutil.ErrorResp` with
  `errs.NewInvalidInputErr` or `errs.NewInternalErr`), and Prometheus names, types, units
  (`_seconds`, `_total`, `_bytes`), and labels. Use a new metric for changed semantics.
  Bound label cardinality. Keep `metrics/alertmanager/pd.rules.yml` and `metrics/grafana/` working.
- Keep TSO, heartbeat, and scheduling low-allocation. Use `ConstLabels` for fixed process
  dimensions. Pre-cache bounded `WithLabelValues` handles, skip updates without events, call
  `DeleteLabelValues` on teardown, and cancel background timers and goroutines.
- Lock across state and metric transitions. Order locks consistently and return copies
  of mutable state.
- Sign with `git commit -s` (`pkg: concise summary`, <= 70 chars).
