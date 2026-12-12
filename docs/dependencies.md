# Dependencies

The complete set of Go modules for every level. Each version was checked against its published `go.mod` on `proxy.golang.org` to require Go 1.24 or older (the repo pins 1.24.1), including the transitive modules it pulls in.

| Module | Version | `go` directive | Why the standard library is not enough |
| --- | --- | --- | --- |
| `github.com/gin-gonic/gin` | `v1.11.0` | 1.23.0 | Required house style (`gin.New()` with an explicit middleware chain); `net/http` alone would be the fallback. `v1.12.0` requires Go 1.25. |
| `github.com/spf13/cobra` | `v1.10.2` | 1.15 | Required house style: run modes are cobra commands; `flag` has no subcommands. |
| `modernc.org/sqlite` | `v1.46.1` | 1.24.0 | The standard library has `database/sql` but no SQLite driver; this one is pure Go (no cgo, static binary). `v1.46.2` and later require Go 1.25 or 1.26. Its transitive `modernc.org/libc v1.67.6` and `golang.org/x/sys v0.37.0` require Go 1.24.0. |
| `github.com/coder/websocket` | `v1.8.14` | 1.23 | The standard library has no WebSocket client. This one has no dependencies, takes a `context.Context` on every call, and includes `websocket.Accept` for `httptest` servers in tests. `v1.8.16` requires Go 1.26. |

Nothing else is needed: logging is `log/slog`, tests use `testing` and `net/http/httptest`, in-flight sharing and the limiter are written with `sync` and `time`.

## Commands

Run from the repo root. No `go.mod` exists yet:

```bash
go mod init github.com/rebase-master/hackathons-twelvedata
```

```bash
go get github.com/gin-gonic/gin@v1.11.0 github.com/spf13/cobra@v1.10.2 modernc.org/sqlite@v1.46.1 github.com/coder/websocket@v1.8.14
```

`go mod tidy` is to be run later, once code imports these modules; run now, it would remove them from `go.mod` as unused.
