//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/djylb/rowstore/schema"
	"github.com/djylb/rowstore/sqlite"
)

var (
	errAuditIteration = errors.New("injected row iteration I/O failure")
	errAuditUnused    = errors.New("unused")
)

// auditIterationConnector hands out connections directly, so the test
// registers no process-wide driver and may run in parallel.
type auditIterationConnector struct{}

func (auditIterationConnector) Connect(context.Context) (driver.Conn, error) {
	return auditIterationConn{}, nil
}
func (auditIterationConnector) Driver() driver.Driver { return auditIterationDriver{} }

type auditIterationDriver struct{}

func (auditIterationDriver) Open(string) (driver.Conn, error) { return auditIterationConn{}, nil }

type auditIterationConn struct{}

func (auditIterationConn) Prepare(string) (driver.Stmt, error) { return nil, errAuditUnused }
func (auditIterationConn) Close() error                        { return nil }
func (auditIterationConn) Begin() (driver.Tx, error)           { return nil, errAuditUnused }
func (auditIterationConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &auditIterationRows{}, nil
}

type auditIterationRows struct{ sent bool }

func (*auditIterationRows) Columns() []string { return []string{"id", testNameColumn} }
func (*auditIterationRows) Close() error      { return nil }
func (r *auditIterationRows) Next(dest []driver.Value) error {
	if r.sent {
		return errAuditIteration
	}
	r.sent = true
	dest[0], dest[1] = int64(1), "first"
	return nil
}

func TestAuditWriteRangePropagatesIterationError(t *testing.T) {
	t.Parallel()

	db := sql.OpenDB(auditIterationConnector{})
	t.Cleanup(func() { _ = db.Close() })
	rows, err := db.QueryContext(t.Context(), "unused")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rows.Close() })
	table := &schema.Table{Name: testItemsTable, Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: testNameColumn, Kind: schema.Text}}}
	visits := 0
	err = sqlite.VisitWriteRowsForTest(table, rows, func([]any) bool { visits++; return true })
	if !errors.Is(err, errAuditIteration) {
		t.Errorf("write range = %v, want iteration failure", err)
	}
	if !errors.Is(rows.Err(), errAuditIteration) {
		t.Errorf("rows.Err() = %v, want iteration failure", rows.Err())
	}
	if visits != 0 {
		t.Errorf("visited %d partial rows after iteration failed", visits)
	}
}
