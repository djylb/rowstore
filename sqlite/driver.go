//go:build !(mips || mipsle || mips64 || mips64le)

package sqlite

import (
	"errors"

	"modernc.org/sqlite"
)

// driverOK reports whether the SQLite driver is linked on this platform.
const driverOK = true

// sqliteCode returns the extended result code of a driver error, or 0.
func sqliteCode(err error) int {
	if e, ok := errors.AsType[*sqlite.Error](err); ok {
		return e.Code()
	}
	return 0
}
