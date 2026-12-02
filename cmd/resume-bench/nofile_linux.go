//go:build linux

package main

import (
	"fmt"
	"os"
	"syscall"
)

func warnLowOpenFiles(required int) {
	if required <= 0 {
		return
	}
	var lim syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim); err != nil {
		return
	}
	if lim.Cur < uint64(required) {
		fmt.Fprintf(os.Stderr, "[sweep] WARNING: RLIMIT_NOFILE cur=%d < recommended=%d for high concurrency; run 'ulimit -n 65535' to avoid socket exhaustion\n", lim.Cur, required)
	}
}
