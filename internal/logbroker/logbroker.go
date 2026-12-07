package logbroker

import (
	"strings"
	"sync"
)

const (
	maxHistoryLines = 2000
	maxHistoryBytes = 1 << 20
)

// Broker holds bounded log history while executors are running. Durable
// output for completed attempts belongs to the store.
type Broker struct {
	mu    sync.Mutex
	tasks map[string]*taskLog
}

type taskLog struct {
	lines       []string
	bytes       int
	subscribers map[chan string]struct{}
	closed      bool
}

func NewBroker() *Broker {
	return &Broker{tasks: make(map[string]*taskLog)}
}

// Publish records a line and delivers it without blocking on slow consumers.
func (b *Broker) Publish(taskID, line string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	task := b.getOrCreate(taskID)
	if task.closed {
		return
	}
	if len(line) > maxHistoryBytes {
		line = strings.Clone(line[:maxHistoryBytes])
	}
	for len(task.lines) >= maxHistoryLines || task.bytes+len(line) > maxHistoryBytes {
		task.bytes -= len(task.lines[0])
		task.lines[0] = ""
		task.lines = task.lines[1:]
	}
	task.lines = append(task.lines, line)
	task.bytes += len(line)
	for ch := range task.subscribers {
		select {
		case ch <- line:
		default:
		}
	}
}

// Subscribe replays retained history and delivers live lines. The caller must
// unsubscribe and consult durable task state after subscribing to handle a
// task that completed concurrently.
func (b *Broker) Subscribe(taskID string) (<-chan string, func()) {
	b.mu.Lock()
	defer b.mu.Unlock()

	task := b.getOrCreate(taskID)
	ch := make(chan string, len(task.lines)+128)
	for _, line := range task.lines {
		ch <- line
	}
	if task.closed {
		close(ch)
		return ch, func() {}
	}
	task.subscribers[ch] = struct{}{}
	return ch, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if _, ok := task.subscribers[ch]; !ok {
			return
		}
		delete(task.subscribers, ch)
		close(ch)
		if len(task.subscribers) == 0 && len(task.lines) == 0 {
			delete(b.tasks, taskID)
		}
	}
}

// Close closes subscribers and retains history until Cleanup.
func (b *Broker) Close(taskID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if task := b.tasks[taskID]; task != nil {
		task.closeSubscribers()
	}
}

// Cleanup removes an attempt's history and subscriptions after its output
// has been persisted.
func (b *Broker) Cleanup(taskID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if task := b.tasks[taskID]; task != nil {
		task.closeSubscribers()
		delete(b.tasks, taskID)
	}
}

func (b *Broker) getOrCreate(taskID string) *taskLog {
	task := b.tasks[taskID]
	if task == nil {
		task = &taskLog{subscribers: make(map[chan string]struct{})}
		b.tasks[taskID] = task
	}
	return task
}

func (task *taskLog) closeSubscribers() {
	task.closed = true
	for ch := range task.subscribers {
		close(ch)
	}
	clear(task.subscribers)
}
