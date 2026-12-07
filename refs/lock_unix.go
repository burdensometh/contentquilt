//go:build linux || darwin || dragonfly || freebsd || netbsd || openbsd

package refs

import "syscall"

// lockExclusive serializes ledger critical sections across processes on this host.
func lockExclusive(fd uintptr) error { return syscall.Flock(int(fd), syscall.LOCK_EX) }

func lockRelease(fd uintptr) error { return syscall.Flock(int(fd), syscall.LOCK_UN) }
