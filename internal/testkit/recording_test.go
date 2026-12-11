package testkit

import (
	"fmt"
	"sync"
	"testing"
)

type recordingTB struct {
	testing.TB

	mu     sync.Mutex
	errors []string
	fatals []string
	skips  []string
}

type terminalTB string

func newRecordingTB(t *testing.T) *recordingTB { return &recordingTB{TB: t} }

func (r *recordingTB) Helper() {}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.mu.Lock()
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
	r.mu.Unlock()
}

func (r *recordingTB) Fatalf(format string, args ...any) {
	r.mu.Lock()
	r.fatals = append(r.fatals, fmt.Sprintf(format, args...))
	r.mu.Unlock()
	panic(terminalTB("fatal"))
}

func (r *recordingTB) Skipf(format string, args ...any) {
	r.mu.Lock()
	r.skips = append(r.skips, fmt.Sprintf(format, args...))
	r.mu.Unlock()
	panic(terminalTB("skip"))
}

func (r *recordingTB) counts() (testErrors, fatals, skips int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.errors), len(r.fatals), len(r.skips)
}

func captureTBTermination(fn func()) (kind terminalTB) {
	defer func() {
		if recovered := recover(); recovered != nil {
			var ok bool
			kind, ok = recovered.(terminalTB)
			if !ok {
				panic(recovered)
			}
		}
	}()
	fn()
	return ""
}
