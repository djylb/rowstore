package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/djylb/rowstore/schema"
)

// OfflineRead reads a stopped database under the backend lock. A clean
// database is read in immutable mode; one with a nonempty journal is
// copied, journals included, to a private temporary directory where SQLite
// may recover it, so the stored files never change.
func (b *Backend) OfflineRead(ctx context.Context, fsys schema.FS, d *schema.Desc, fn func(schema.RTx) error) (err error) {
	if b.temporary || b.c.Path == "" {
		return errors.New("sqlite: OfflineRead needs a database file")
	}
	if err := b.checkClosed(); err != nil {
		return err
	}
	if fsys == nil {
		return errors.New("sqlite: FS is required")
	}
	lock, err := fsys.Lock(b.c.LockName)
	if err != nil {
		return fmt.Errorf("%w: %w", schema.ErrLocked, err)
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	return withOfflineFile(ctx, b.c.Path, func(path string, private bool) (err error) {
		options := "?mode=ro&immutable=1"
		if private {
			options = "?mode=rw"
		}
		db, err := sql.Open("sqlite", fileURI(path)+options)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, db.Close()) }()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return classify(err)
		}
		defer func() { _ = tx.Rollback() }()
		var n int
		err = tx.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='meta'`).Scan(&n)
		if err != nil || n == 0 {
			return classify(err)
		}
		reader := &Backend{d: d, sql: make([]tableSQL, len(d.Tables))}
		for i := range d.Tables {
			reader.sql[i] = tableStatements(&d.Tables[i])
		}
		return fn(&rtx{b: reader, q: readQ{ctx, tx}})
	})
}

// OpenColdTarget opens the database under the backend lock and checks it.
// The lock is held until finish has closed the database and removed a
// file this call created.
func (b *Backend) OpenColdTarget(ctx context.Context, fsys schema.FS, d *schema.Desc, check func(schema.RTx) error) (func(bool) error, error) {
	if b.temporary || b.c.Path == "" {
		return nil, errors.New("sqlite: OpenColdTarget needs a database file")
	}
	if err := b.checkClosed(); err != nil {
		return nil, err
	}
	if fsys == nil {
		return nil, errors.New("sqlite: FS is required")
	}
	lock, err := fsys.Lock(b.c.LockName)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", schema.ErrLocked, err)
	}
	removeNew, err := reserveFile(b.c.Path)
	if err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	var once sync.Once
	var finishErr error
	finish := func(preserve bool) error {
		once.Do(func() {
			finishErr = b.Close()
			if !preserve && removeNew != nil {
				finishErr = errors.Join(finishErr, removeNew())
			}
			finishErr = errors.Join(finishErr, lock.Close())
		})
		return finishErr
	}
	if _, err := b.open(ctx, fsys, d); err != nil {
		return nil, errors.Join(err, finish(false))
	}
	if err := b.Read(ctx, check); err != nil {
		return nil, errors.Join(err, finish(false))
	}
	return finish, nil
}

// journalSuffixes name the files SQLite may need to recover a database.
var journalSuffixes = []string{"-wal", "-journal"}

// withOfflineFile calls read on the stopped database at path, or on a
// private copy with its nonempty journals when recovery could write. An
// absent database returns nil without calling read.
func withOfflineFile(ctx context.Context, path string, read func(path string, private bool) error) (err error) {
	// SQLite resolves the main file name before deriving the journal names.
	resolved, err := filepath.EvalSymlinks(path)
	if errors.Is(err, os.ErrNotExist) {
		if _, linkErr := os.Lstat(path); errors.Is(linkErr, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if err != nil {
		return err
	}
	path = resolved
	var journals []string
	for _, suffix := range journalSuffixes {
		info, statErr := os.Stat(path + suffix)
		if errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if statErr != nil {
			return statErr
		}
		if info.Size() > 0 {
			journals = append(journals, suffix)
		}
	}
	if len(journals) == 0 {
		return read(path, false)
	}
	dir, err := os.MkdirTemp("", "rowstore-offline-*")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	staging := filepath.Join(dir, "db")
	for _, suffix := range append(journals, "") {
		if err := copyFile(ctx, path+suffix, staging+suffix); err != nil {
			return err
		}
	}
	return read(staging, true)
}

func copyFile(ctx context.Context, src, dst string) (err error) {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, in.Close()) }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	// Copy in bounded chunks so a large database stays cancellable.
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := io.CopyN(out, in, 1<<20); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// reserveFile creates path exclusively. When path already exists, cleanup
// is nil; otherwise cleanup removes the file this call created, refusing
// one that has since been replaced.
func reserveFile(path string) (cleanup func() error, err error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if errors.Is(err, os.ErrExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	owned, statErr := file.Stat()
	if err := errors.Join(statErr, file.Close()); err != nil {
		return nil, errors.Join(err, os.Remove(path))
	}
	return func() error {
		current, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if !os.SameFile(owned, current) {
			return fmt.Errorf("sqlite: %s was replaced during the restore", path)
		}
		for _, suffix := range []string{"-wal", "-journal", "-shm"} {
			if err := os.Remove(path + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		return os.Remove(path)
	}, nil
}
