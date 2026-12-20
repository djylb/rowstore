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

var (
	errColdTargetPath      = errors.New("sqlite: OpenColdTarget needs a database file")
	errOfflinePath         = errors.New("sqlite: OfflineRead needs a database file")
	errRestoreFileReplaced = errors.New("was replaced during the restore")
)

// OfflineRead reads a stopped database under the backend lock. A clean
// database is read in immutable mode; one with a nonempty journal is
// copied, journals included, to a private temporary directory where SQLite
// may recover it, so the stored files never change.
func (b *Backend) OfflineRead(ctx context.Context, fsys schema.FS, d *schema.Desc, fn func(schema.RTx) error) (err error) {
	if b.temporary || b.c.Path == "" {
		return errOfflinePath
	}
	if closedErr := b.checkClosed(); closedErr != nil {
		return closedErr
	}
	if fsys == nil {
		return errMissingFS
	}
	lock, err := fsys.Lock(b.c.LockName)
	if err != nil {
		return fmt.Errorf("%w: %w", schema.ErrLocked, err)
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	return withOfflineFile(ctx, b.c.Path, func(path string, private bool) error {
		return readOfflineDB(ctx, path, private, d, fn)
	})
}

func readOfflineDB(ctx context.Context, path string, private bool, d *schema.Desc, fn func(schema.RTx) error) (err error) {
	options := "?mode=ro&immutable=1"
	if private {
		options = "?mode=rw"
	}
	db, err := sql.Open("sqlite", fileURI(path)+options)
	if err != nil {
		return fmt.Errorf("sqlite: open offline database: %w", err)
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
	return fn(&rtx{b: reader, d: d, sql: reader.sql, q: readQueryer(ctx, tx)})
}

// OpenColdTarget opens the database under the backend lock and checks it.
// The lock is held until finish has closed the database and removed a
// file this call created.
func (b *Backend) OpenColdTarget(ctx context.Context, fsys schema.FS, d *schema.Desc, check func(schema.RTx) error) (func(bool) error, error) {
	if b.temporary || b.c.Path == "" {
		return nil, errColdTargetPath
	}
	if err := b.checkClosed(); err != nil {
		return nil, err
	}
	if fsys == nil {
		return nil, errMissingFS
	}
	lock, err := fsys.Lock(b.c.LockName)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", schema.ErrLocked, err)
	}
	removeNew, err := reserveFile(b.c.Path)
	if err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	finish := b.coldTargetFinish(lock, removeNew)
	if _, err := b.open(ctx, fsys, d); err != nil {
		return nil, errors.Join(err, finish(false))
	}
	if err := b.Read(ctx, check); err != nil {
		return nil, errors.Join(err, finish(false))
	}
	return finish, nil
}

func (b *Backend) coldTargetFinish(lock io.Closer, removeNew func() error) func(bool) error {
	var once sync.Once
	var finishErr error
	return func(preserve bool) error {
		once.Do(func() {
			finishErr = b.Close()
			if !preserve {
				finishErr = errors.Join(finishErr, removeNew())
			}
			finishErr = errors.Join(finishErr, lock.Close())
		})
		return finishErr
	}
}

// withOfflineFile calls read on the stopped database at path, or on a
// private copy with its nonempty journals when recovery could write. An
// absent database returns nil without calling read.
func withOfflineFile(ctx context.Context, path string, read func(path string, private bool) error) error {
	// SQLite resolves the main file name before deriving the journal names.
	resolved, err := filepath.EvalSymlinks(path)
	if errors.Is(err, os.ErrNotExist) {
		if _, linkErr := os.Lstat(path); errors.Is(linkErr, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("sqlite: resolve database path: %w", err)
	}
	if err != nil {
		return fmt.Errorf("sqlite: resolve database path: %w", err)
	}
	path = resolved
	journals, err := nonemptyJournals(path)
	if err != nil {
		return err
	}
	if len(journals) == 0 {
		return read(path, false)
	}
	return recoverOfflineCopy(ctx, path, journals, read)
}

func nonemptyJournals(path string) ([]string, error) {
	var journals []string
	for _, suffix := range [...]string{"-wal", "-journal"} {
		info, statErr := os.Stat(path + suffix)
		if errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if statErr != nil {
			return nil, fmt.Errorf("sqlite: stat journal: %w", statErr)
		}
		if info.Size() > 0 {
			journals = append(journals, suffix)
		}
	}
	return journals, nil
}

func recoverOfflineCopy(ctx context.Context, path string, journals []string, read func(string, bool) error) (err error) {
	dir, err := os.MkdirTemp("", "rowstore-offline-*")
	if err != nil {
		return fmt.Errorf("sqlite: create temporary directory: %w", err)
	}
	defer func() { err = errors.Join(err, os.RemoveAll(dir)) }()
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("sqlite: open recovery directory: %w", err)
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	const staging = "db"
	for _, suffix := range append(journals, "") {
		if err := copyFile(ctx, path+suffix, root, staging+suffix); err != nil {
			return err
		}
	}
	return read(filepath.Join(dir, staging), true)
}

const (
	copyChunkSize   = 1 << 20
	privateFileMode = 0o600
)

func copyFile(ctx context.Context, src string, root *os.Root, dst string) (err error) {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("sqlite: open file: %w", err)
	}
	defer func() { err = errors.Join(err, in.Close()) }()
	out, err := root.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, privateFileMode)
	if err != nil {
		return fmt.Errorf("sqlite: open file: %w", err)
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	// Copy in bounded chunks so a large database stays cancellable.
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("sqlite: check copy context: %w", err)
		}
		if _, err := io.CopyN(out, in, copyChunkSize); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("sqlite: copy database: %w", err)
		}
	}
}

// reserveFile creates path exclusively. When path already exists, cleanup
// does nothing; otherwise cleanup removes the file this call created, refusing
// one that has since been replaced.
func reserveFile(path string) (func() error, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, privateFileMode)
	if errors.Is(err, os.ErrExist) {
		return func() error { return nil }, nil
	}
	if err != nil {
		return nil, fmt.Errorf("sqlite: open file: %w", err)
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
			return fmt.Errorf("sqlite: stat database: %w", err)
		}
		if !os.SameFile(owned, current) {
			return fmt.Errorf("sqlite: %s %w", path, errRestoreFileReplaced)
		}
		for _, suffix := range []string{"-wal", "-journal", "-shm"} {
			if err := os.Remove(path + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("sqlite: remove file: %w", err)
			}
		}
		return os.Remove(path)
	}, nil
}
