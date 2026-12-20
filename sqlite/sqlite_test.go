//go:build !(mips || mipsle || mips64 || mips64le)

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

var (
	errUnexpectedImage = errors.New("unexpected image header")
)

type fileSystem string

func (f fileSystem) Lock(name string) (io.Closer, error) {
	root, err := os.OpenRoot(string(f))
	if err != nil {
		return nil, fmt.Errorf("open lock directory: %w", err)
	}
	file, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("create lock: %w", err), root.Close())
	}
	return lockFile{file: file, root: root, name: name}, nil
}

func (f fileSystem) Glob(pattern string) ([]string, error) {
	paths, err := filepath.Glob(filepath.Join(string(f), pattern))
	for i := range paths {
		paths[i] = filepath.Base(paths[i])
	}
	if err != nil {
		return paths, fmt.Errorf("sqlite: glob files: %w", err)
	}
	return paths, nil
}

func (f fileSystem) Remove(name string) error {
	if err := os.Remove(filepath.Join(string(f), name)); err != nil {
		return fmt.Errorf("sqlite: remove file: %w", err)
	}
	return nil
}

type lockFile struct {
	file *os.File
	root *os.Root
	name string
}

func (l lockFile) Close() error {
	return errors.Join(l.file.Close(), l.root.Remove(l.name), l.root.Close())
}

func TestSQLiteImageRoundTrip(t *testing.T) {
	t.Parallel()

	d := schema.MustBuild(1, []schema.Table{
		{Name: testMetaTable, PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: testSchemaColumn, Kind: schema.Int},
		}},
		{Name: testItemsTable, PK: []int{0}, Cols: []schema.Col{
			{Name: "id", Kind: schema.Int}, {Name: testNameColumn, Kind: schema.Text},
		}, Index: []schema.Index{{Name: "item_names", Cols: []int{1}, Unique: true}}},
	})
	source := openImageSource(t, d)

	for _, tc := range []struct {
		name     string
		position []byte
	}{
		{"opaque", []byte{0xff, 0, 0x80}},
		{"empty", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			target := openImageBackend(t, d, "target.db", t.TempDir())
			checkImageRoundTrip(t, d, source, target, tc.position)
		})
	}
}

func openImageBackend(t *testing.T, d *schema.Desc, name, dir string) *sqlite.Backend {
	t.Helper()
	b := sqlite.File(filepath.Join(dir, name), name+".lock")
	if _, err := b.Open(t.Context(), fileSystem(dir), d); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	return b
}

func openImageSource(t *testing.T, d *schema.Desc) *sqlite.Backend {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	source := openImageBackend(t, d, "source.db", dir)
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
	return source
}

func checkImageRoundTrip(t *testing.T, d *schema.Desc, source, target *sqlite.Backend, position []byte) {
	t.Helper()
	ctx := t.Context()
	var image bytes.Buffer
	meta, err := source.Export(ctx, &image, func([]any) ([]byte, error) { return position, nil })
	if err != nil || meta.Schema != 1 {
		t.Fatalf("export metadata = %+v, error = %v", meta, err)
	}
	checked := false
	check := func(hdr schema.ImageHeader, row []any) error {
		checked = true
		if hdr.Schema != 1 || !bytes.Equal(hdr.Position, position) || d.MetaOf(row).Schema != 1 {
			return fmt.Errorf("%w %+v or meta row %v", errUnexpectedImage, hdr, row)
		}
		return nil
	}
	if err := target.Import(ctx, bytes.NewReader(image.Bytes()), check); err != nil {
		t.Fatal(err)
	}
	if !checked {
		t.Fatal("import skipped the image check")
	}
	checkTamperedImage(t, target, &image, len(position) > 0)

	var restored bytes.Buffer
	if _, err := target.Export(ctx, &restored, func([]any) ([]byte, error) { return position, nil }); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(image.Bytes(), restored.Bytes()) {
		t.Fatal("image changed during round trip")
	}
}

func checkTamperedImage(t *testing.T, target *sqlite.Backend, image *bytes.Buffer, hasPosition bool) {
	t.Helper()
	ctx := t.Context()
	tampered := append(bytes.Clone(image.Bytes()), 0)
	if err := target.Import(ctx, bytes.NewReader(tampered), nil); err == nil {
		t.Fatal("import accepted data after the image checksum")
	}
	if hasPosition {
		tampered = bytes.Clone(image.Bytes())
		tampered[len(schema.ImageMagic)+4+1] ^= 0xff
		if err := target.Import(ctx, bytes.NewReader(tampered), nil); err == nil {
			t.Fatal("import accepted a changed position with the original checksum")
		}
	}
}

func TestDriverOpensFileBackend(t *testing.T) {
	t.Parallel()

	if sqlite.Driver().Name != "sqlite" {
		t.Fatalf("driver name %q", sqlite.Driver().Name)
	}
	b, err := sqlite.Driver().Open(filepath.Join(t.TempDir(), "store.db"))
	if err != nil || b == nil {
		t.Fatalf("sqlite.Driver().Open = %v, %v", b, err)
	}
	if _, ok := b.(*sqlite.Backend); !ok {
		t.Fatalf("sqlite.Driver().Open returned %T", b)
	}
}
