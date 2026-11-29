package sqlite_test

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

type fileSystem string

func (f fileSystem) Lock(name string) (io.Closer, error) {
	path := filepath.Join(string(f), name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return lockFile{file}, nil
}

func (f fileSystem) Glob(pattern string) ([]string, error) {
	paths, err := filepath.Glob(filepath.Join(string(f), pattern))
	for i := range paths {
		paths[i] = filepath.Base(paths[i])
	}
	return paths, err
}

func (f fileSystem) Remove(name string) error {
	return os.Remove(filepath.Join(string(f), name))
}

type lockFile struct{ file *os.File }

func (l lockFile) Close() error {
	return errors.Join(l.file.Close(), os.Remove(l.file.Name()))
}

func TestSQLiteImageRoundTrip(t *testing.T) {
	ctx := t.Context()
	d := schema.MustBuild(1, []schema.Table{
		{Name: "meta", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "schema", Kind: schema.Int},
			{Name: "cluster_epoch", Kind: schema.Int}, {Name: "lsn", Kind: schema.Int},
		}},
		{Name: "items", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "name", Kind: schema.Text},
		}, Index: []schema.Index{{Name: "item_names", Cols: []int{1}, Unique: true}}},
	})
	open := func(name string) *sqlite.Backend {
		t.Helper()
		dir := t.TempDir()
		b := sqlite.File(filepath.Join(dir, name), name+".lock")
		if _, err := b.Open(ctx, fileSystem(dir), d); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := b.Close(); err != nil {
				t.Error(err)
			}
		})
		return b
	}
	source := open("source.db")
	tx, err := source.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := tx.Put(0, []any{int64(1), int64(1), int64(2), int64(3)}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(1, []any{int64(1), "oak"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	var image bytes.Buffer
	meta, err := source.Export(ctx, &image)
	if err != nil || meta != (schema.Meta{Schema: 1, Epoch: 2, LSN: 3}) {
		t.Fatalf("export metadata = %+v, error = %v", meta, err)
	}
	target := open("target.db")
	if err := target.Import(ctx, bytes.NewReader(image.Bytes()), nil); err != nil {
		t.Fatal(err)
	}
	tampered := append(bytes.Clone(image.Bytes()), 0)
	if err := target.Import(ctx, bytes.NewReader(tampered), nil); err == nil {
		t.Fatal("import accepted data after the image checksum")
	}

	var restored bytes.Buffer
	if _, err := target.Export(ctx, &restored); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(image.Bytes(), restored.Bytes()) {
		t.Fatal("image changed during round trip")
	}
}

func TestDriverOpensFileBackend(t *testing.T) {
	if sqlite.Driver.Name != "sqlite" {
		t.Fatalf("driver name %q", sqlite.Driver.Name)
	}
	b, err := sqlite.Driver.Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil || b == nil {
		t.Fatalf("sqlite.Driver.Open = %v, %v", b, err)
	}
	if _, ok := b.(*sqlite.Backend); !ok {
		t.Fatalf("sqlite.Driver.Open returned %T", b)
	}
}
