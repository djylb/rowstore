//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

var (
	errMigrationFailed = errors.New("migration failed")
)

const (
	migrationSuccess         = "success"
	migrationCallbackFailure = "callback failure"
)

type migrationCase struct {
	name        string
	wantError   string
	targets     []int
	wantVersion int
	wantChanges int
}

func TestSQLiteMigrations(t *testing.T) {
	t.Parallel()

	for _, tc := range []migrationCase{
		{name: migrationSuccess, targets: []int{4, 5, 6}, wantVersion: 6, wantChanges: 2},
		{name: "missing step", targets: []int{5}, wantError: "no migration", wantVersion: 4},
		{name: "duplicate masks missing step", targets: []int{5, 5}, wantError: "no migration", wantVersion: 4},
		{name: migrationCallbackFailure, targets: []int{5, 6}, wantError: errMigrationFailed.Error(), wantVersion: 5, wantChanges: 1},
		{name: "cancelled", targets: []int{5, 6}, wantError: context.Canceled.Error(), wantVersion: 5, wantChanges: 1},
		{name: "foreign key violation", targets: []int{5, 6}, wantError: "1 foreign key violations", wantVersion: 5, wantChanges: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkMigration(t, tc)
		})
	}
}

func checkMigration(t *testing.T, tc migrationCase) {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	const name = "store.db"
	path := filepath.ToSlash(filepath.Join(dir, name))

	desc, db := seedMigrationDB(t, path, name, fileSystem(dir))

	migrationCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	steps := testMigrationSteps(t, tc, cancel)

	fsys := fileSystem(dir)
	if tc.name == migrationSuccess {
		seedMigrationBackups(t, dir, name)
	}
	b := sqlite.New(sqlite.Config{Path: path, LockName: name + ".lock", Migrations: steps})
	meta, err := b.Open(ctx, fsys, desc)
	if err != nil || meta.Schema != 4 {
		t.Fatalf("Open = %+v, %v", meta, err)
	}
	t.Cleanup(func() { _ = b.Close() })
	err = b.Migrate(migrationCtx, meta.Schema, desc.Schema)
	checkMigrationError(t, tc, err)
	checkMigrationState(t, db, tc.wantVersion, tc.wantChanges)
	checkMigrationForeignKeys(t, b, desc)
	checkMigrationBackups(t, tc, fsys, path, name)
}

func checkMigrationError(t *testing.T, tc migrationCase, err error) {
	t.Helper()
	if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
		t.Fatalf("Migrate error = %v, want %q", err, tc.wantError)
	}
	if tc.name == migrationCallbackFailure && !errors.Is(err, errMigrationFailed) {
		t.Fatalf("Migrate did not wrap the callback error: %v", err)
	}
}

func openMigrationDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?mode=rw")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func checkMigrationState(t *testing.T, db *sql.DB, version, changes int) {
	t.Helper()
	var gotVersion, gotChanges, children int
	err := db.QueryRowContext(t.Context(), `SELECT schema,
			(SELECT count(*) FROM sqlite_schema WHERE name IN ('step5', 'step6')),
			(SELECT count(*) FROM child) FROM meta WHERE id=1`).Scan(&gotVersion, &gotChanges, &children)
	if err != nil || gotVersion != version || gotChanges != changes || children != 1 {
		t.Fatalf("schema=%d, changes=%d, children=%d, err=%v; want %d, %d, 1", gotVersion, gotChanges, children, err, version, changes)
	}
}

func seedMigrationDB(t *testing.T, path, name string, fsys fileSystem) (*schema.Desc, *sql.DB) {
	t.Helper()
	ctx := t.Context()
	initial := sqlite.File(path, name+".lock")
	desc := schema.MustBuild(6, []schema.Table{
		{Name: testMetaTable, PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: testSchemaColumn, Kind: schema.Int},
		}},
		{Name: "parent", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int}}},
		{Name: "child", PK: []int{0}, Cols: []schema.Col{{Name: "id", Kind: schema.Int, Ref: "parent"}}},
	})
	if _, err := initial.Open(ctx, fsys, desc); err != nil {
		t.Fatal(err)
	}
	if err := initial.Close(); err != nil {
		t.Fatal(err)
	}
	db := openMigrationDB(t, path)
	if _, err := db.ExecContext(ctx, `INSERT INTO meta VALUES(1, 4);
		INSERT INTO parent VALUES(1);
		INSERT INTO child VALUES(1);`); err != nil {
		t.Fatal(err)
	}

	return desc, db
}

func testMigrationSteps(t *testing.T, tc migrationCase, cancel context.CancelFunc) []sqlite.Migration {
	t.Helper()
	steps := make([]sqlite.Migration, 0, len(tc.targets))
	for _, to := range tc.targets {
		steps = append(steps, sqlite.Migration{To: to, Run: func(ctx context.Context, tx *sql.Tx) error {
			return runTestMigration(ctx, t, tx, to, tc.name, cancel)
		}})
	}

	return steps
}

func runTestMigration(ctx context.Context, t *testing.T, tx *sql.Tx, to int, outcome string, cancel context.CancelFunc) error {
	t.Helper()
	if to == 4 {
		t.Fatal("executed a migration outside the requested range")
	}
	table := "step5"
	if to == 6 {
		table = "step6"
	}
	if _, err := tx.ExecContext(ctx, "CREATE TABLE "+table+" (id INTEGER PRIMARY KEY)"); err != nil {
		return fmt.Errorf("sqlite: execute SQL: %w", err)
	}
	if to == 5 {
		// Replacing the parent must leave the child in place.
		_, err := tx.ExecContext(ctx, `DELETE FROM parent; INSERT INTO parent VALUES(1)`)
		if err != nil {
			return fmt.Errorf("sqlite: execute SQL: %w", err)
		}
		return nil
	}
	return completeTestMigration(ctx, t, tx, outcome, cancel)
}

func completeTestMigration(ctx context.Context, t *testing.T, tx *sql.Tx, outcome string, cancel context.CancelFunc) error {
	t.Helper()
	var version int
	if err := tx.QueryRowContext(ctx, `SELECT schema FROM meta WHERE id=1`).Scan(&version); err != nil {
		return fmt.Errorf("sqlite: scan row: %w", err)
	}
	if version != 5 {
		t.Fatalf("second step saw schema %d, want 5", version)
	}
	switch outcome {
	case migrationCallbackFailure:
		return errMigrationFailed
	case "cancelled":
		cancel()
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("migration canceled: %w", err)
		}
		return nil
	case "foreign key violation":
		_, err := tx.ExecContext(ctx, `INSERT INTO child VALUES(2)`)
		if err != nil {
			return fmt.Errorf("sqlite: execute SQL: %w", err)
		}
		return nil
	}
	return nil
}

func seedMigrationBackups(t *testing.T, dir, name string) {
	t.Helper()
	for i := 1; i <= sqlite.PreMigrateKeep; i++ {
		file := filepath.Join(dir, name+".pre-"+strconv.Itoa(i)+".db")
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func checkMigrationForeignKeys(t *testing.T, b *sqlite.Backend, desc *schema.Desc) {
	t.Helper()
	ctx := t.Context()
	tx, err := b.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	child := desc.ByName("child")
	if child == nil {
		t.Fatal("migrated schema has no child table")
	}
	if err := tx.Put(child.ID, []any{int64(2)}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, schema.ErrConstraint) {
		t.Fatalf("commit after migration = %v, want foreign key enforcement", err)
	}
}

func checkMigrationBackups(t *testing.T, tc migrationCase, fsys fileSystem, path, name string) {
	t.Helper()
	copies, err := fsys.Glob(name + ".pre-*.db")
	if err != nil {
		t.Fatal(err)
	}
	var wantCopies []string
	switch {
	case tc.name == migrationSuccess:
		wantCopies = []string{"store.db.pre-2.db", "store.db.pre-3.db", "store.db.pre-4.db"}
	case tc.wantChanges != 0:
		wantCopies = []string{"store.db.pre-4.db"}
	}
	if !slices.Equal(copies, wantCopies) {
		t.Fatalf("backup files = %v, want %v", copies, wantCopies)
	}
	if len(wantCopies) > 0 {
		checkMigrationState(t, openMigrationDB(t, path+".pre-4.db"), 4, 0)
	}
}
