// Package payment is a demo payment provider for Chronos workers: charges and refunds keyed by
// the task's idempotency key, so duplicate deliveries move money once.
//
//	POST /charges {"key": "...", "amount": 3000}  200 charged (repeats return the same charge), 409 if voided
//	POST /refunds {"key": "..."}                  200; refunding a key never charged voids it, so a late charge is refused
//	GET  /charges                                 every charge, by key
package payment

import (
	"encoding/json"
	"net/http"
	"sync"
)

// Charge is the ledger entry for one idempotency key.
type Charge struct {
	Amount   int    `json:"amount"`
	State    string `json:"state"`    // charged | refunded | voided (refunded before any charge arrived)
	Requests int    `json:"requests"` // charge requests received for this key, duplicates included
}

// Ledger is an in-memory payment provider. shortcut: in memory, a real demo across restarts needs a table.
type Ledger struct {
	mu      sync.Mutex
	charges map[string]*Charge
}

func NewLedger() *Ledger { return &Ledger{charges: map[string]*Charge{}} }

// Charge moves amount once per key. ok is false if the key was voided by an earlier refund.
func (l *Ledger) Charge(key string, amount int) (c Charge, ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.charges[key]
	if e == nil {
		e = &Charge{Amount: amount, State: "charged"}
		l.charges[key] = e
	}
	e.Requests++
	return *e, e.State != "voided"
}

// Refund undoes key's charge once. With no charge yet it voids the key, so a charge still in
// flight (a worker that lost its lease but hasn't noticed) cannot land afterwards.
func (l *Ledger) Refund(key string) Charge {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.charges[key]
	switch {
	case e == nil:
		e = &Charge{State: "voided"}
		l.charges[key] = e
	case e.State == "charged":
		e.State = "refunded"
	}
	return *e
}

// Snapshot returns a copy of every entry.
func (l *Ledger) Snapshot() map[string]Charge {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make(map[string]Charge, len(l.charges))
	for k, v := range l.charges {
		out[k] = *v
	}
	return out
}

func (l *Ledger) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charges", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Key    string `json:"key"`
			Amount int    `json:"amount"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.Key == "" || req.Amount <= 0 {
			http.Error(w, "key and a positive amount are required", http.StatusBadRequest)
			return
		}
		c, ok := l.Charge(req.Key, req.Amount)
		if !ok {
			w.WriteHeader(http.StatusConflict)
		}
		_ = json.NewEncoder(w).Encode(c)
	})
	mux.HandleFunc("POST /refunds", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Key string `json:"key"`
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.Key == "" {
			http.Error(w, "key is required", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(l.Refund(req.Key))
	})
	mux.HandleFunc("GET /charges", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(l.Snapshot())
	})
	return mux
}
