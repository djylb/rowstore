package rowstore_test

import (
	"context"
	"fmt"

	"github.com/djylb/rowstore/memory"
	"github.com/djylb/rowstore/schema"
)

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

func Example() {
	ctx := context.Background()
	store := memory.New()
	defer func() { _ = store.Close() }()
	if err := open(ctx, store, nil); err != nil {
		panic(err)
	}
	if err := put(ctx, store, users, int64(7), "ada"); err != nil {
		panic(err)
	}
	fmt.Println(userNamed(ctx, store, "ada"))
	// Output: [7 ada] <nil>
}
