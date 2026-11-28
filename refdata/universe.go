package refdata

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/alpacahq/marketstore/v4/utils/log"
)

// Security is one entry of the universe: what the master ingests.
type Security struct {
	ID     int64
	Ticker string
	// FirstListed is the first trading date when known. Backfill starts no
	// earlier than this.
	FirstListed *time.Time
	Kind        string // equity, etf, adr or bond
}

// UniverseDelta is a change of the universe. A rename is the old ticker
// removed and the new one added, with the same security ID.
type UniverseDelta struct {
	Added   []Security
	Removed []Security
}

// Empty reports whether d changes nothing.
func (d UniverseDelta) Empty() bool { return len(d.Added) == 0 && len(d.Removed) == 0 }

// universeState is the last universe read, and who to tell when it changes.
type universeState struct {
	mu          sync.Mutex
	known       map[string]Security // by ticker; nil until the first read
	subscribers map[int]chan UniverseDelta
	nextID      int
}

// Universe reads the current universe, sorted by ticker.
func (s *Store) Universe(ctx context.Context) ([]Security, error) {
	rows, err := s.pool.Query(ctx,
		"SELECT security_id, ticker, first_listed, kind FROM "+Schema+".universe ORDER BY ticker")
	if err != nil {
		return nil, fmt.Errorf("read the universe: %w", err)
	}
	defer rows.Close()
	var out []Security
	for rows.Next() {
		var sec Security
		var listed *time.Time
		if err := rows.Scan(&sec.ID, &sec.Ticker, &listed, &sec.Kind); err != nil {
			return nil, fmt.Errorf("read the universe: %w", err)
		}
		if listed != nil {
			d := time.Date(listed.Year(), listed.Month(), listed.Day(), 0, 0, 0, 0, time.UTC)
			sec.FirstListed = &d
		}
		out = append(out, sec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the universe: %w", err)
	}
	s.universe.mu.Lock()
	if s.universe.known == nil {
		s.universe.known = byTicker(out)
	}
	s.universe.mu.Unlock()
	return out, nil
}

// SubscribeUniverse returns a channel that receives every change of the
// universe that Refresh finds, and a function that ends the subscription.
// Deltas are never dropped: a subscriber must keep reading, or Refresh blocks.
func (s *Store) SubscribeUniverse() (<-chan UniverseDelta, func()) {
	s.universe.mu.Lock()
	defer s.universe.mu.Unlock()
	if s.universe.subscribers == nil {
		s.universe.subscribers = map[int]chan UniverseDelta{}
	}
	id := s.universe.nextID
	s.universe.nextID++
	ch := make(chan UniverseDelta, 8)
	s.universe.subscribers[id] = ch
	var once sync.Once
	return ch, func() {
		once.Do(func() {
			s.universe.mu.Lock()
			delete(s.universe.subscribers, id)
			s.universe.mu.Unlock()
			close(ch)
		})
	}
}

// Refresh reads the universe again and, when it changed since the last read,
// sends the change to every subscriber and returns it. The sync calls it after
// committing; calling it periodically also catches changes made outside the
// sync. The first read only records the universe and returns no change.
func (s *Store) Refresh(ctx context.Context) (UniverseDelta, error) {
	s.refreshMu.Lock()
	defer s.refreshMu.Unlock()

	s.universe.mu.Lock()
	before := s.universe.known
	s.universe.mu.Unlock()

	current, err := s.Universe(ctx)
	if err != nil {
		return UniverseDelta{}, err
	}
	now := byTicker(current)
	if before == nil {
		return UniverseDelta{}, nil
	}
	delta := diffUniverse(before, now)

	s.universe.mu.Lock()
	s.universe.known = now
	subs := make([]chan UniverseDelta, 0, len(s.universe.subscribers))
	for _, ch := range s.universe.subscribers {
		subs = append(subs, ch)
	}
	s.universe.mu.Unlock()

	if !delta.Empty() {
		for _, ch := range subs {
			select {
			case ch <- delta:
			case <-ctx.Done():
				return delta, ctx.Err()
			}
		}
	}
	return delta, nil
}

func byTicker(secs []Security) map[string]Security {
	m := make(map[string]Security, len(secs))
	for _, sec := range secs {
		m[sec.Ticker] = sec
	}
	return m
}

// diffUniverse compares by ticker and security: a ticker now held by another
// security is a removal and an addition.
func diffUniverse(before, now map[string]Security) UniverseDelta {
	var d UniverseDelta
	for t, sec := range now {
		if old, ok := before[t]; !ok || old.ID != sec.ID {
			d.Added = append(d.Added, sec)
		}
	}
	for t, old := range before {
		if sec, ok := now[t]; !ok || sec.ID != old.ID {
			d.Removed = append(d.Removed, old)
		}
	}
	sort.Slice(d.Added, func(i, j int) bool { return d.Added[i].Ticker < d.Added[j].Ticker })
	sort.Slice(d.Removed, func(i, j int) bool { return d.Removed[i].Ticker < d.Removed[j].Ticker })
	return d
}

// RefreshEvery calls Refresh every interval until ctx ends, logging changes
// and errors. The master runs it, so universe changes made outside the sync
// (by hand, or by an older tool) still reach the subscribers.
func (s *Store) RefreshEvery(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		delta, err := s.Refresh(ctx)
		switch {
		case err != nil && ctx.Err() == nil:
			log.Warn("[refdata] refresh the universe: %v", err)
		case !delta.Empty():
			log.Info("[refdata] universe changed: %d added, %d removed", len(delta.Added), len(delta.Removed))
		}
	}
}
