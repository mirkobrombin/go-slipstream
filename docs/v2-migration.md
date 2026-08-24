# Migrating to Slipstream v2

Slipstream v2 changes the module identity and every public import path. It also
moves its Warp integration to Warp v2, updates Foundation to v2.4.0, and raises
the minimum Go version to 1.25.

## Module path

Update the requirement:

```sh
go get github.com/mirkobrombin/go-slipstream/v2@latest
```

Replace imports such as:

```go
import "github.com/mirkobrombin/go-slipstream/pkg/engine"
```

with:

```go
import "github.com/mirkobrombin/go-slipstream/v2/pkg/engine"
```

The major version belongs to the module and import path. Source packages remain
under `pkg`; the repository does not add a physical `v2` directory.

## Warp

Slipstream now imports Warp through:

```text
github.com/mirkobrombin/go-warp/v2
```

The store adapter uses `go-warp/v2/adapter`, the engine cache uses
`go-warp/v2/cache`, and `sync.Manager` accepts a
`go-warp/v2/syncbus.Bus`. Any application that passes Warp values into these
APIs must update its Warp imports in the same change.

Remove requirements for `github.com/mirkobrombin/go-warp` and
`github.com/mirkobrombin/go-warp/v1` after the migration.

## Foundation

Slipstream uses `github.com/mirkobrombin/go-foundation/v2` v2.4.0. Its
runtime references remain in `core/options` and `core/safemap`. Remove any
remaining Foundation v1 requirement from the application runtime graph.

## Dependency changes

The v2 release updates the runtime dependency graph, including Warp 2.0.0,
Foundation 2.4.0, klauspost/compress 1.19.2, Prometheus client 1.24.1,
OpenTelemetry 1.45.0, go-redis 9.22.0, and GORM 1.31.2.

The nested benchmark module uses MongoDB Driver v2.8.0. Custom benchmark code
must remove the context argument from `mongo.Connect` and use
`options.UpdateOne()` for update options.

## Verification

After changing imports:

```sh
go mod tidy
go build ./...
go test -race ./...
go vet ./...
```

The repository CI also runs three shuffled test passes, Foundation checks,
`govulncheck`, and blocking EUProvGuard scans for the runtime and examples
modules.
