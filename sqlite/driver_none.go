//go:build mips || mipsle || mips64 || mips64le

package sqlite

// modernc.org/sqlite does not build here: such builds omit the driver and Open returns an error.
const driverOK = false

func sqliteCode(error) int { return 0 }
