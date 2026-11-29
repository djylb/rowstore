# Rowstore

Rowstore stores typed rows in SQLite. Define tables and ordered indexes in
`schema`, then use `sqlite` for durable writes, consistent reads, and image
export and import. The SQLite driver is written in Go.

```sh
go get github.com/djylb/rowstore/sqlite
```

## Open a database

Build a descriptor with `schema.Build`. Table IDs follow the order in the
descriptor. Column and index positions are zero-based, with index 0
reserved for the primary key.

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

## Read, write, and copy rows

- Use `Read` for a consistent view. `Get` reads by primary key, and
  `Range` iterates an ordered index between inclusive key bounds.
- Use `Begin` for the single writer. Defer `Rollback` while preparing
  the write. A successful `Commit` makes it durable. An error matching
  `schema.ErrNotCommitted` confirms rollback. For any other commit error,
  reopen and inspect the durable state before retrying.
- Use `Export(ctx, w, position)` to stream a consistent image to an
  `io.Writer`. Supply your position as a byte slice, or use `nil` for
  an empty position. Use `Import` to atomically replace the contents of
  a database with an image for the same descriptor. An optional
  `schema.ImageCheck` receives the header (including `Position`) and
  meta row before commit.
- Use `WithImageMagic` if your application defines its own eight-byte
  format identifier. Configure both endpoints with the same identifier.

Use `go doc` on the `schema` and `sqlite` packages for API details.
