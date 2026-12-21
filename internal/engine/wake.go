package engine

import (
	"context"
	"encoding/json"
	"sync"
	"time"
)

// Wake-ups for idle long-polls.
//
// After a commit makes tasks ready, kick wakes exactly that many idle pollers per queue on this
// server, and the notifier tells other servers the same counts via one coalesced NOTIFY.
// Waking every poller instead (a thundering herd) showed up in the benchmark as claim
// contention and worse latency as more pollers waited.
//
// NOTIFY is deliberately not sent inside state transactions: Postgres serialises the commits of
// notifying transactions behind a global lock held through the WAL flush, which capped the
// whole engine near one commit per fsync. Wake-ups are only hints: pollers recheck every
// PollRecheck, so a lost one costs latency, never correctness.

// waiters holds idle pollers per queue. A poller waiting on several queues is registered in each;
// its buffered channel accepts one wake-up, carrying the queue it was woken for.
type waiters struct {
	mu      sync.Mutex
	byQueue map[string][]chan string
}

func (w *waiters) add(queues []string) chan string {
	ch := make(chan string, 1)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.byQueue == nil {
		w.byQueue = map[string][]chan string{}
	}
	for _, q := range queues {
		w.byQueue[q] = append(w.byQueue[q], ch)
	}
	return ch
}

// forget unregisters ch. If it was woken but its owner won't claim (it got another task, or timed
// out), the wake-up is passed to the next poller on that queue so the ready task isn't stranded.
func (w *waiters) forget(queues []string, ch chan string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, q := range queues {
		// Remove every occurrence: queues may repeat a name, and add registers ch once per entry.
		kept := w.byQueue[q][:0]
		for _, c := range w.byQueue[q] {
			if c != ch {
				kept = append(kept, c)
			}
		}
		w.setLocked(q, kept)
	}
	select {
	case q := <-ch:
		w.wakeLocked(q, 1)
	default:
	}
}

// wake wakes up to n idle pollers on queue (n < 0: all of them), oldest first.
func (w *waiters) wake(queue string, n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.wakeLocked(queue, n)
}

func (w *waiters) wakeLocked(queue string, n int) {
	list := w.byQueue[queue]
	if len(list) == 0 {
		return // nobody idle on this queue (byQueue may still be nil)
	}
	for len(list) > 0 && n != 0 {
		ch := list[0]
		list = list[1:]
		select {
		case ch <- queue:
			n--
		default: // already woken via another of its queues
		}
	}
	w.setLocked(queue, list)
}

// setLocked stores a queue's waiters, dropping the key when empty so client-chosen queue names don't pile up.
func (w *waiters) setLocked(queue string, list []chan string) {
	if len(list) == 0 {
		delete(w.byQueue, queue)
	} else {
		w.byQueue[queue] = list
	}
}

func (w *waiters) wakeAll() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for q := range w.byQueue {
		w.wakeLocked(q, -1)
	}
}

// maxNotifyPayload keeps under Postgres's 8000-byte NOTIFY payload limit.
const maxNotifyPayload = 7900

type notification struct {
	From  string         `json:"from"`
	Ready map[string]int `json:"ready"`
}

// payload encodes n, or returns "" if it would exceed the NOTIFY limit: receivers can't parse an
// empty payload, so they wake all their pollers instead.
func (n notification) payload() string {
	b, _ := json.Marshal(n)
	if len(b) > maxNotifyPayload {
		return ""
	}
	return string(b)
}

// kick is called after a commit that made tasks ready: ready counts new tasks per queue.
func (e *Engine) kick(ready map[string]int) {
	if len(ready) == 0 {
		return
	}
	e.pendingMu.Lock()
	for q, n := range ready {
		e.waiters.wake(q, n)
		e.pending[q] += n
	}
	e.pendingMu.Unlock()
	select {
	case e.notify <- struct{}{}:
	default: // a NOTIFY is already pending; it will carry these counts too
	}
}

func (e *Engine) notifier(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.notify:
		}
		e.pendingMu.Lock()
		n := notification{From: e.id, Ready: e.pending}
		e.pending = map[string]int{}
		e.pendingMu.Unlock()
		nctx, cancel := context.WithTimeout(ctx, e.PassTimeout)
		_, err := e.pool.Exec(nctx, `SELECT pg_notify($1, $2)`, notifyChannel, n.payload())
		cancel()
		if err != nil && ctx.Err() == nil {
			e.log.Warn("notify", "err", err)
		}
	}
}

func (e *Engine) listen(ctx context.Context) {
	for ctx.Err() == nil {
		if err := e.listenOnce(ctx); err != nil && ctx.Err() == nil {
			e.log.Error("listen", "err", err)
			time.Sleep(time.Second)
		}
	}
}

func (e *Engine) listenOnce(ctx context.Context) error {
	conn, err := e.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "LISTEN "+notifyChannel); err != nil {
		return err
	}
	e.waiters.wakeAll() // notifications may have been missed while disconnected
	for {
		msg, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			return err
		}
		var n notification
		if json.Unmarshal([]byte(msg.Payload), &n) != nil {
			e.waiters.wakeAll()
			continue
		}
		if n.From == e.id {
			continue // our own pollers were woken directly by kick
		}
		for q, c := range n.Ready {
			e.waiters.wake(q, c)
		}
	}
}
