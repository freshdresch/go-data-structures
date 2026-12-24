//go:build !unix

package timerwheel_test

import "time"

// processCPU reports false, because the process's CPU time is read only on Unix.
func processCPU() (time.Duration, bool) {
	return 0, false
}
