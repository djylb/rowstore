# rowstore

**Store typed rows in a few tables with ordered indexes, without writing SQL,
and keep the choice of the database open.**

Use it when your program

- keeps its settings, users or devices in one local file and wants
  transactions and lookups by index;
- should run its tests against memory and its releases against SQLite;
- must copy, check or replace the whole store while it runs, for example for a
  backup, a restore or a standby.

It has no query language: you read by primary key or by a range of an index.
If you need joins, sums or ad-hoc queries, use `database/sql`. There is one
writer at a time and one process per store, so it does not suit a database that
several servers share.

What it gives you over SQL statements of your own:

- **One description** in Go for tables, indexes and references. The SQLite
  schema and statements come from it.
- **The same rules in every backend.** A test suite, `storetest`, checks a
  backend against them, also one you write.
- **Images.** `Export` writes a consistent copy with a checksum while the
  program works. `Import` replaces everything or nothing.
- **Definite commits.** After a failed commit you know whether it was undone or
  must be checked.
- **No cgo.** The SQLite driver is pure Go and only the `sqlite` module has it.

```sh
go get github.com/djylb/rowstore/sqlite
```

Requires Go 1.27. The root module has no dependencies.

## Example

```go
// Table numbers are the positions in the description.
const (
	meta = iota
	users
)

func tables() []schema.Table {
	return []schema.Table{
		{Name: "meta", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int},
		}},
		{Name: "users", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "name", Kind: schema.Text},
		}, Index: []schema.Index{{Name: "users_by_name", Cols: []int{1}, Unique: true}}},
	}
}

func put(ctx context.Context, store schema.Backend, table uint16, row ...any) error {
	tx, err := store.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback()
	if err := tx.Put(table, row); err != nil {
		return fmt.Errorf("put row: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

func open(ctx context.Context, store schema.Backend, files schema.FS) error {
	desc, err := schema.Build(1, tables()) // version 1 of the tables
	if err != nil {
		return fmt.Errorf("describe tables: %w", err)
	}
	found, err := store.Open(ctx, files, desc)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	if found.Schema == 0 { // a new store: note its version
		return put(ctx, store, meta, int64(1), int64(desc.Schema))
	}
	return nil
}

func userNamed(ctx context.Context, store schema.Backend, name string) ([]any, error) {
	var user []any
	err := store.Read(ctx, func(tx schema.RTx) error {
		key := []any{name} // index 1 is the first one after the primary key
		return tx.Range(users, 1, key, key, false, 1, func(row []any) bool {
			user = row
			return true
		})
	})
	if err != nil {
		return nil, fmt.Errorf("find user %q: %w", name, err)
	}
	return user, nil
}
```

The store is `sqlite.File("app.db", "")` in the program and `memory.New()` in its
tests. The rest is the same.

## Packages

| You want | Package |
| --- | --- |
| to describe tables, or to write a backend | `rowstore/schema` |
| a durable store in one SQLite file | `rowstore/sqlite` (its own module) |
| a store in memory for tests and dry runs | `rowstore/memory` |
| to test a backend of yours | `rowstore/storetest` |

## Good to know

- The description needs a `meta` table as above. When `Open` returns schema 0,
  the store is new: write row 1 with your version.
- `Open` takes a `schema.FS`, whose `Lock` must keep other processes out. Use
  your own file lock. `storetest.OSFS` is for tests: its lock file stays behind
  after a crash.
- Values are `int64`, `float64`, `string`, `[]byte` or `nil`; an `int` is an
  error. A row has all columns in the described order.
- After an error from `Commit` that is not `schema.ErrNotCommitted`, open the
  store again and look before you repeat the write.
- To change tables later, raise the version and list the steps in
  `sqlite.Config.Migrations`. `Migrate` copies the file first.

See the API reference of
[schema](https://pkg.go.dev/github.com/djylb/rowstore/schema) and
[sqlite](https://pkg.go.dev/github.com/djylb/rowstore/sqlite) for the rest.

## License

[Apache-2.0](LICENSE)
