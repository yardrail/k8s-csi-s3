//go:build !linux

package mounter

// monotonicNow is only known on Linux, where systemd runs.
var monotonicNow = func() (uint64, bool) { return 0, false }
