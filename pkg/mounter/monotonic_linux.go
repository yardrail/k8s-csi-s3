package mounter

import "golang.org/x/sys/unix"

// monotonicNow returns CLOCK_MONOTONIC in microseconds, the clock and unit of
// systemd's *TimestampMonotonic properties.
var monotonicNow = func() (uint64, bool) {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return 0, false
	}
	return uint64(ts.Sec)*1e6 + uint64(ts.Nsec)/1e3, true
}
