package engine

import (
	"fmt"
	"testing"
	"time"
)

func TestWaitersWakeExactlyNAndForwardUnusedWakeups(t *testing.T) {
	var w waiters
	a := w.add([]string{"q1"})
	b := w.add([]string{"q1", "q2"})
	c := w.add([]string{"q2"})

	w.wake("q1", 1) // oldest q1 waiter only
	if len(a) != 1 || len(b) != 0 {
		t.Fatalf("wake 1 on q1: a=%d b=%d", len(a), len(b))
	}

	w.wake("q2", 1) // b is oldest on q2
	if len(b) != 1 || len(c) != 0 {
		t.Fatalf("wake 1 on q2: b=%d c=%d", len(b), len(c))
	}

	// b got a different task and leaves: its q2 wake-up must pass to c, not vanish.
	w.forget([]string{"q1", "q2"}, b)
	if q := <-c; q != "q2" {
		t.Fatalf("forwarded wake-up = %q", q)
	}

	// A woken waiter isn't woken twice, and wake(-1) reaches everyone left.
	d := w.add([]string{"q1"})
	e := w.add([]string{"q1"})
	w.wake("q1", -1)
	if len(d) != 1 || len(e) != 1 {
		t.Fatalf("wake all: d=%d e=%d", len(d), len(e))
	}
}

func TestWakeWithNoWaitersIsSafe(t *testing.T) {
	var w waiters
	w.wake("never-seen", 3)
	w.wakeAll()
}

func TestForgetWithDuplicateQueuesLeavesNothingBehind(t *testing.T) {
	var w waiters
	ch := w.add([]string{"q", "q"})
	w.forget([]string{"q", "q"}, ch)
	if len(w.byQueue) != 0 {
		t.Fatalf("stale waiters left: %v", w.byQueue)
	}
	live := w.add([]string{"q"})
	w.wake("q", 1)
	if len(live) != 1 {
		t.Fatal("wake-up went to a stale channel instead of the live poller")
	}
}

func TestOversizedNotifyFallsBackToWakeAll(t *testing.T) {
	small := notification{From: "s", Ready: map[string]int{"q": 1}}
	if small.payload() == "" {
		t.Fatal("small notification dropped")
	}
	big := notification{From: "s", Ready: map[string]int{}}
	for i := range 100 {
		big.Ready[fmt.Sprintf("%0128d", i)] = 1 // 100 max-length queue names
	}
	if p := big.payload(); p != "" {
		t.Fatalf("oversized payload sent (%d bytes)", len(p))
	}
}

func TestPruneSeenDropsOnlyExpiredEntries(t *testing.T) {
	e := New(nil, nil)
	e.seen.Store("old", seenWorker{at: time.Now().Add(-2 * registryThrottle)})
	e.seen.Store("new", seenWorker{at: time.Now()})
	e.pruneSeen()
	if _, ok := e.seen.Load("old"); ok {
		t.Error("expired entry kept")
	}
	if _, ok := e.seen.Load("new"); !ok {
		t.Error("fresh entry dropped")
	}
}
