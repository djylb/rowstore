package sqlite

import (
	"database/sql"

	"github.com/djylb/rowstore/schema"
)

// DriverOKForTest reports whether the SQLite driver is linked.
func DriverOKForTest() bool { return driverError() == nil }

// DriverUnavailableErrorForTest returns the error Open reports without a driver.
func DriverUnavailableErrorForTest() error { return errDriverUnavailable }

// CandidateForTest returns the candidate backend of a new Backend.
func CandidateForTest(c Config) (*Backend, bool) {
	b, ok := New(c).Candidate().(*Backend)
	return b, ok
}

// TempDirForTest returns the directory held by an open candidate.
func TempDirForTest(b *Backend) string { return b.tempDir }

// VisitWriteRowsForTest runs the write-range row visitor on rows.
func VisitWriteRowsForTest(t *schema.Table, rows *sql.Rows, fn func([]any) bool) error {
	return (&rtx{}).visitWriteRows(t, rows, fn)
}

// WriterForTest exposes the write connection for fault injection and WAL setup.
func WriterForTest(b *Backend) *sql.Conn { return b.wc }

// ReadPoolForTest exposes the read pool to pin and inspect WAL snapshots.
func ReadPoolForTest(b *Backend) *sql.DB { return b.rdb }

// SQLiteCodeForTest reports the extended code of a driver error.
func SQLiteCodeForTest(err error) int { return sqliteCode(err) }

// FileURIForTest returns the database URI used by the backend.
func FileURIForTest(path string) string { return fileURI(path) }
