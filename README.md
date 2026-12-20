# Rowstore

Rowstore stores typed rows behind a small backend contract. Define tables
and ordered indexes in `schema`, then use a backend for durable writes,
consistent reads, image export and import, and whole-store restores.

| Package | Module | Contents |
|---|---|---|
| `schema` | `github.com/djylb/rowstore` | Descriptions, the backend contract, row and image encodings |
| `memory` | `github.com/djylb/rowstore` | In-memory reference backend for tests and dry runs |
| `storetest` | `github.com/djylb/rowstore` | Conformance suite for backends |
| `sqlite` | `github.com/djylb/rowstore/sqlite` | Durable SQLite backend with a pure Go driver |

The root module has no dependencies. Only the `sqlite` module pulls in the
SQLite driver.

```sh
go get github.com/djylb/rowstore/sqlite
```

## Open a database

Build a descriptor with `schema.Build`. Table IDs follow the order in the
descriptor. Column and index positions are zero-based, with index 0
reserved for the primary key.

Names use ASCII letters, digits, and underscores. Index names are unique
across all tables.

Include a `meta` table with integer columns `id` and `schema`. Use
`id` as its primary key. When `Open` reports schema 0, initialize row 1
with the descriptor version.

Pass a `schema.FS` implementation to `Open`. Its `Lock` method should
provide an exclusive process lock for the database and release it when the
returned handle closes. If the implementation uses rooted paths, pass the
SQLite database path and a separate rooted lock name to `sqlite.File`.

```go
backend := sqlite.File(databasePath, lockName)
meta, err := backend.Open(ctx, files, desc)
if err != nil {
    return err
}
defer backend.Close()

if meta.Schema == 0 {
    tx, err := backend.Begin(ctx)
    if err != nil {
        return err
    }
    defer tx.Rollback()
    row := []any{int64(1), int64(desc.Schema)}
    if err := tx.Put(desc.ByName("meta").ID, row); err != nil {
        return err
    }
    if err := tx.Commit(); err != nil {
        return err
    }
}
```

The example uses the column order listed above. Supply every column in the
order used by your descriptor. Use `int64`, `float64`, `string`,
`[]byte`, or `nil` for row values.

## Upgrade an existing database

Use `sqlite.New` with `Config.Migrations` to supply the SQLite schema
changes for your application. List steps in ascending target version, with
one step for each target version after the oldest schema you support, up
through `desc.Schema`. For example, to upgrade version 1 to 2:

```go
backend := sqlite.New(sqlite.Config{
    Path:     databasePath,
    LockName: lockName,
    Migrations: []sqlite.Migration{
        {
            To: 2,
            Run: func(ctx context.Context, tx *sql.Tx) error {
                _, err := tx.ExecContext(ctx,
                    "ALTER TABLE items ADD COLUMN label TEXT NOT NULL DEFAULT ''")
                return err
            },
        },
    },
})
```

After `Open`, if `meta.Schema` is positive and less than `desc.Schema`,
call `backend.Migrate(ctx, meta.Schema, desc.Schema)` before reading or
writing rows. Each callback uses the supplied transaction for its SQL.
SQLite checks foreign keys before committing each step. On error, the
failing step rolls back and any earlier committed steps remain. The
database copy taken before the upgrade is at `<path>.pre-<from>.db`;
the newest `sqlite.PreMigrateKeep` copies are retained. Use a lock name
that mirrors the database name with a `.lock` suffix so the filesystem
can find the copies.

## Read, write, and copy rows

- Use `Read` for a consistent view. `Get` reads by primary key, and
  `Range` iterates an ordered index between inclusive key bounds.
- Use `Begin` for the single writer. Defer `Rollback` while preparing
  changes. A transaction cannot be reused after `Commit`, `Rollback`, or
  closing its backend. SQLite invalidates a write transaction and attempts
  rollback after a statement fails with a disk, memory, or interruption
  error; inspect that error before starting a new transaction. A successful
  `Commit` makes the writes durable. An error matching
  `schema.ErrNotCommitted` confirms rollback. For any other commit error,
  reopen and inspect the durable state before retrying.
- Use `Export(ctx, w, position)` to stream a consistent image to an
  `io.Writer`. `position` is a `schema.PositionFunc` that receives the
  meta row of the exported read and returns the position bytes, so the
  position always matches the exported state; use `nil` for an empty
  position. Use `Import` to atomically replace the contents of
  a database with an image for the same descriptor. An optional
  `schema.ImageCheck` receives the header (including `Position`) and
  meta row before commit.
- The default image format identifier is `ROWIMG01`. Use `WithImageMagic`
  if your application defines its own eight-byte identifier. Configure
  both endpoints with the same identifier. `Desc.AppendImageHeader` and
  `Desc.ParseImageHeader` use the descriptor's identifier.

## Restore a whole store

Backends that implement `schema.RestoreBackend` stage a replacement in a
candidate and install it in one transaction:

```go
candidate := backend.Candidate()
if _, err := candidate.Open(ctx, files, desc); err != nil {
    return err
}
defer candidate.Close()
if err := candidate.Import(ctx, image, nil); err != nil {
    return err
}
err := backend.InstallCandidate(ctx, candidate, func(target, staged schema.RTx) error {
    // Compare the current and staged meta rows; an error installs nothing.
    return nil
})
```

The SQLite candidate is a database in a private temporary directory that is
removed when the candidate closes. An error matching `schema.ErrCommitUnknown` from `Import` or
`InstallCandidate` means the outcome is unknown.

`schema.ColdBackend` works on a stopped store under the backend lock.
`OfflineRead` reads it without changing its files; SQLite recovers a
database with a pending journal from a private temporary copy.
`OpenColdTarget` opens the store, runs a check on its contents, and returns
`finish`; only its first call acts. Call `InstallCandidate`, then `finish(true)` to keep the result,
or `finish(false)` to close and remove a store that the call created.

## Test a backend

Run `storetest.Run` with a factory that returns a constructor for one new
location and the `schema.FS` the backends use. The suite covers locking,
transactions, ranges, unique and reference constraints, images, and the
restore interfaces the backend implements. `storetest.OSFS` provides a
`schema.FS` for operating-system paths.

To check that your descriptor's indexes cover the SQLite statements the
backend generates, call `CheckPlans` on an open `sqlite.Backend` in a
test. It reports each key read, write, delete, and index range whose
query plan scans, builds an automatic index, or sorts. Ranges on unique
indexes over nullable, non-sparse columns are skipped, since those
indexes only enforce uniqueness.

Use `go doc` on each package for API details.
