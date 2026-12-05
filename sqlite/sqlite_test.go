package sqlite_test

import (
	"bytes"
	"errors"
	"fmt"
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
		}},
		{Name: "items", PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: "name", Kind: schema.Text},
		}, Index: []schema.Index{{Name: "item_names", Cols: []int{1}, Unique: true}}},
	})
	open := func(name string, dir string) *sqlite.Backend {
		t.Helper()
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
	dir := t.TempDir()
	source := open("source.db", dir)
	tx, err := source.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := tx.Put(0, []any{int64(1), int64(1)}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(1, []any{int64(1), "oak"}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	if meta, err := source.Open(ctx, fileSystem(dir), d); err != nil || meta.Schema != 1 {
		t.Fatalf("reopen metadata = %+v, error = %v", meta, err)
	}
	target := open("target.db", t.TempDir())
	for _, tc := range []struct {
		name     string
		position []byte
	}{
		{"opaque", []byte{0xff, 0, 0x80}},
		{"empty", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var image bytes.Buffer
			meta, err := source.Export(ctx, &image, func([]any) ([]byte, error) { return tc.position, nil })
			if err != nil || meta.Schema != 1 {
				t.Fatalf("export metadata = %+v, error = %v", meta, err)
			}
			checked := false
			check := func(hdr schema.ImageHeader, row []any) error {
				checked = true
				if hdr.Schema != 1 || !bytes.Equal(hdr.Position, tc.position) || d.MetaOf(row).Schema != 1 {
					return fmt.Errorf("unexpected image header %+v or meta row %v", hdr, row)
				}
				return nil
			}
			if err := target.Import(ctx, bytes.NewReader(image.Bytes()), check); err != nil {
				t.Fatal(err)
			}
			if !checked {
				t.Fatal("import skipped the image check")
			}
			tampered := append(bytes.Clone(image.Bytes()), 0)
			if err := target.Import(ctx, bytes.NewReader(tampered), nil); err == nil {
				t.Fatal("import accepted data after the image checksum")
			}
			if len(tc.position) > 0 {
				tampered = bytes.Clone(image.Bytes())
				tampered[len(schema.ImageMagic)+4+1] ^= 0xff
				if err := target.Import(ctx, bytes.NewReader(tampered), nil); err == nil {
					t.Fatal("import accepted a changed position with the original checksum")
				}
			}

			var restored bytes.Buffer
			if _, err := target.Export(ctx, &restored, func([]any) ([]byte, error) { return tc.position, nil }); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(image.Bytes(), restored.Bytes()) {
				t.Fatal("image changed during round trip")
			}
		})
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
