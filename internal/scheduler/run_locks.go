package scheduler

import "sync"

type runLock struct {
	mu   sync.Mutex
	refs int
}

// lockRun serializes control operations on one run and releases its lock
// entry once the last operation or waiter leaves.
func (s *Scheduler) lockRun(runID string) func() {
	s.runLocksMu.Lock()
	lock := s.runLocks[runID]
	if lock == nil {
		lock = &runLock{}
		s.runLocks[runID] = lock
	}
	lock.refs++
	s.runLocksMu.Unlock()

	lock.mu.Lock()
	return func() {
		lock.mu.Unlock()
		s.runLocksMu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(s.runLocks, runID)
		}
		s.runLocksMu.Unlock()
	}
}
