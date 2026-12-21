//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite

import (
	"errors"

	"modernc.org/sqlite"
)

// driverError reports why the SQLite driver is unavailable; it is linked here.
func driverError() error { return nil }

// sqliteCode returns the extended result code of a driver error, or 0.
func sqliteCode(err error) int {
	if e, ok := errors.AsType[*sqlite.Error](err); ok {
		return e.Code()
	}
	return 0
}
