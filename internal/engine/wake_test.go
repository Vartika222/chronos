package engine

import "testing"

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
