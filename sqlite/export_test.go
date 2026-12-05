package sqlite

import "database/sql"

// WriterForTest exposes the write connection for fault injection and WAL setup.
func WriterForTest(b *Backend) *sql.Conn { return b.wc }

// ReadPoolForTest exposes the read pool to pin and inspect WAL snapshots.
func ReadPoolForTest(b *Backend) *sql.DB { return b.rdb }

// SQLiteCodeForTest reports the extended code of a driver error.
func SQLiteCodeForTest(err error) int { return sqliteCode(err) }

// FileURIForTest returns the database URI used by the backend.
func FileURIForTest(path string) string { return fileURI(path) }
