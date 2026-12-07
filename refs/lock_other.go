//go:build !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

package refs

// On platforms without flock the ledger still reloads before every operation,
// but concurrent processes are not serialized against each other.
func lockExclusive(fd uintptr) error { return nil }

func lockRelease(fd uintptr) error { return nil }
