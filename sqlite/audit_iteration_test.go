//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"sync"
	"testing"

	"github.com/djylb/rowstore/schema"
)

var auditIterationError = errors.New("injected row iteration I/O failure")
var auditDriverOnce sync.Once

type auditIterationDriver struct{}

func (auditIterationDriver) Open(string) (driver.Conn, error) { return auditIterationConn{}, nil }

type auditIterationConn struct{}

func (auditIterationConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (auditIterationConn) Close() error                        { return nil }
func (auditIterationConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (auditIterationConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return &auditIterationRows{}, nil
}

type auditIterationRows struct{ sent bool }

func (*auditIterationRows) Columns() []string { return []string{"id", "name"} }
func (*auditIterationRows) Close() error      { return nil }
func (r *auditIterationRows) Next(dest []driver.Value) error {
	if r.sent {
		return auditIterationError
	}
	r.sent = true
	dest[0], dest[1] = int64(1), "first"
	return nil
}

func TestAuditWriteRangePropagatesIterationError(t *testing.T) {
	auditDriverOnce.Do(func() { sql.Register("rowstore-audit-iteration", auditIterationDriver{}) })
	db, err := sql.Open("rowstore-audit-iteration", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.QueryContext(context.Background(), "unused")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	table := &schema.Table{Name: "items", Cols: []schema.Col{{Name: "id", Kind: schema.Int}, {Name: "name", Kind: schema.Text}}}
	visits := 0
	err = (&rtx{}).visitWriteRows(table, rows, func([]any) bool { visits++; return true })
	if !errors.Is(err, auditIterationError) {
		t.Errorf("write range = %v, want iteration failure", err)
	}
	if visits != 0 {
		t.Errorf("visited %d partial rows after iteration failed", visits)
	}
}
