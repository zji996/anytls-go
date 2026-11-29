package util

import (
	"sync/atomic"
	"time"
)

func NewDeadlineWatcher(ddl time.Duration, timeOut func()) (done func()) {
	var stopped atomic.Bool
	t := time.AfterFunc(ddl, func() {
		if stopped.CompareAndSwap(false, true) {
			timeOut()
		}
	})
	return func() {
		if stopped.CompareAndSwap(false, true) {
			t.Stop()
		}
	}
}
