package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

func TestSQLiteMigrations(t *testing.T) {
	failed := errors.New("migration failed")
	for _, tc := range []struct {
		name        string
		wantError   string
		targets     []int
		wantVersion int
		wantChanges int
	}{
		{name: "success", targets: []int{4, 5, 6}, wantVersion: 6, wantChanges: 2},
		{name: "missing step", targets: []int{5}, wantError: "no migration", wantVersion: 4},
		{name: "duplicate masks missing step", targets: []int{5, 5}, wantError: "no migration", wantVersion: 4},
		{name: "callback failure", targets: []int{5, 6}, wantError: failed.Error(), wantVersion: 5, wantChanges: 1},
		{name: "cancelled", targets: []int{5, 6}, wantError: context.Canceled.Error(), wantVersion: 5, wantChanges: 1},
		{name: "foreign key violation", targets: []int{5, 6}, wantError: "1 foreign key violations", wantVersion: 5, wantChanges: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			const name = "store.db"
			path := filepath.ToSlash(filepath.Join(dir, name))
			openSQL := func(path string) *sql.DB {
				t.Helper()
				db, err := sql.Open("sqlite", "file:"+path+"?mode=rw")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				return db
			}
			checkState := func(db *sql.DB, version, changes int) {
				t.Helper()
				var gotVersion, gotChanges, children int
				err := db.QueryRowContext(ctx, `SELECT schema,
					(SELECT count(*) FROM sqlite_schema WHERE name IN ('step5', 'step6')),
					(SELECT count(*) FROM child) FROM meta WHERE id=1`).Scan(&gotVersion, &gotChanges, &children)
				if err != nil || gotVersion != version || gotChanges != changes || children != 1 {
					t.Fatalf("schema=%d, changes=%d, children=%d, err=%v; want %d, %d, 1", gotVersion, gotChanges, children, err, version, changes)
				}
			}

			initial := sqlite.File(path, name+".lock")
			desc := schema.MustBuild(6, []schema.Table{
				{Name: "meta", PK: []int{0}, Cols: []schema.Col{
					{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int},
				}},
				{Name: "parent", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}}},
				{Name: "child", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int, Ref: "parent"}}},
			})
			if _, err := initial.Open(ctx, fileSystem(dir), desc); err != nil {
				t.Fatal(err)
			}
			if err := initial.Close(); err != nil {
				t.Fatal(err)
			}
			db := openSQL(path)
			if _, err := db.ExecContext(ctx, `INSERT INTO meta VALUES(1, 4);
				INSERT INTO parent VALUES(1);
				INSERT INTO child VALUES(1);`); err != nil {
				t.Fatal(err)
			}

			migrationCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			var steps []sqlite.Migration
			for _, to := range tc.targets {
				steps = append(steps, sqlite.Migration{To: to, Run: func(ctx context.Context, tx *sql.Tx) error {
					if to == 4 {
						t.Fatal("executed a migration outside the requested range")
					}
					table := "step5"
					if to == 6 {
						table = "step6"
					}
					if _, err := tx.ExecContext(ctx, "CREATE TABLE "+table+" (id INTEGER PRIMARY KEY)"); err != nil {
						return err
					}
					if to == 5 {
						// Replacing the parent must leave the child in place.
						_, err := tx.ExecContext(ctx, `DELETE FROM parent; INSERT INTO parent VALUES(1)`)
						return err
					}
					var version int
					if err := tx.QueryRowContext(ctx, `SELECT schema FROM meta WHERE id=1`).Scan(&version); err != nil {
						return err
					}
					if version != 5 {
						t.Fatalf("second step saw schema %d, want 5", version)
					}
					switch tc.name {
					case "callback failure":
						return failed
					case "cancelled":
						cancel()
						return ctx.Err()
					case "foreign key violation":
						_, err := tx.ExecContext(ctx, `INSERT INTO child VALUES(2)`)
						return err
					}
					return nil
				}})
			}

			fsys := fileSystem(dir)
			if tc.name == "success" {
				for i := 1; i <= sqlite.PreMigrateKeep; i++ {
					file := filepath.Join(dir, name+".pre-"+strconv.Itoa(i)+".db")
					if err := os.WriteFile(file, nil, 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			b := sqlite.New(sqlite.Config{Path: path, LockName: name + ".lock", Migrations: steps})
			meta, err := b.Open(ctx, fsys, desc)
			if err != nil || meta.Schema != 4 {
				t.Fatalf("Open = %+v, %v", meta, err)
			}
			t.Cleanup(func() { _ = b.Close() })
			err = b.Migrate(migrationCtx, meta.Schema, desc.Schema)
			if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("Migrate error = %v, want %q", err, tc.wantError)
			}
			if tc.name == "callback failure" && !errors.Is(err, failed) {
				t.Fatalf("Migrate did not wrap the callback error: %v", err)
			}
			checkState(db, tc.wantVersion, tc.wantChanges)
			tx, err := b.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if err := tx.Put(desc.ByName("child").ID, []any{int64(2)}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); !errors.Is(err, schema.ErrConstraint) {
				t.Fatalf("commit after migration = %v, want foreign key enforcement", err)
			}

			copies, err := fsys.Glob(name + ".pre-*.db")
			if err != nil {
				t.Fatal(err)
			}
			var wantCopies []string
			switch {
			case tc.name == "success":
				wantCopies = []string{"store.db.pre-2.db", "store.db.pre-3.db", "store.db.pre-4.db"}
			case tc.wantChanges != 0:
				wantCopies = []string{"store.db.pre-4.db"}
			}
			if !slices.Equal(copies, wantCopies) {
				t.Fatalf("backup files = %v, want %v", copies, wantCopies)
			}
			if len(wantCopies) > 0 {
				checkState(openSQL(path+".pre-4.db"), 4, 0)
			}
		})
	}
}
