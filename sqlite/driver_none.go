//go:build mips || mipsle || mips64 || mips64le

package sqlite

// modernc.org/sqlite does not build here: such builds omit the driver and Open returns an error.
// driverError reports why the SQLite driver is unavailable.
func driverError() error { return errDriverUnavailable }

func sqliteCode(error) int { return 0 }
