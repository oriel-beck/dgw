package cluster

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/oriel-beck/dgw/internal/store"
)

// Lease timings (PLAN.md): a lease lasts 30 seconds and is renewed every
// 10.
const (
	LeaseTTL   = 30 * time.Second
	LeaseRenew = 10 * time.Second
)

// ErrLost: another process holds the lease now.
var ErrLost = errors.New("cluster: the lease was taken over")

// Lease is one lease as its holder sees it. Valid uses this process's
// clock: the lease counts as valid until the time it had left when last
// granted, measured from before the request, minus a margin, so it ends
// here before it ends in the database.
type Lease struct {
	st     store.Cluster
	name   string
	holder string
	ttl    time.Duration
	info   []byte

	mu    sync.Mutex
	held  bool
	lost  bool
	epoch int64
	until time.Time
}

// NewLease returns lease name for holder; nothing is acquired yet.
func NewLease(st store.Cluster, name, holder string, ttl time.Duration, info []byte) *Lease {
	return &Lease{st: st, name: name, holder: holder, ttl: ttl, info: info}
}

// Name is the lease's name.
func (l *Lease) Name() string { return l.name }

// Acquire takes or renews the lease. It returns false when another
// process holds it, and ErrLost if this process held it before. A
// database error leaves the lease as it was (it may still be valid).
func (l *Lease) Acquire(ctx context.Context) (bool, error) {
	start := time.Now()
	got, ok, err := l.st.AcquireLease(ctx, l.name, l.holder, l.ttl, l.info)
	if err != nil {
		return false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !ok {
		if l.held {
			l.held, l.lost = false, true
			return false, ErrLost
		}
		return false, nil
	}
	margin := l.ttl / 10
	l.held, l.lost, l.epoch, l.until = true, false, got.Epoch, start.Add(got.Left-margin)
	return true, nil
}

// Valid reports whether the lease is held and has not run out.
func (l *Lease) Valid() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held && time.Now().Before(l.until)
}

// Lost reports whether another process took the lease over.
func (l *Lease) Lost() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lost
}

// Epoch is the lease's epoch (0 before it is first acquired).
func (l *Lease) Epoch() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.epoch
}

// WaitValid blocks until the lease is valid, and fails with ErrLost once
// it is taken over.
func (l *Lease) WaitValid(ctx context.Context) error {
	for {
		if l.Valid() {
			return nil
		}
		if l.Lost() {
			return ErrLost
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Release gives the lease up at once (a planned move or shutdown).
func (l *Lease) Release(ctx context.Context) error {
	l.mu.Lock()
	held := l.held
	l.held = false
	l.mu.Unlock()
	if !held {
		return nil
	}
	return l.st.ReleaseLease(ctx, l.name, l.holder)
}

// ActiveConfig configures RunActive.
type ActiveConfig struct {
	Store  store.Cluster
	Name   string // "control" or "rest"
	Holder string // this process
	Info   []byte
	// TTL and Renew default to LeaseTTL and LeaseRenew; Retry, how often
	// a standby tries to take the lease, defaults to 2s.
	TTL, Renew, Retry time.Duration
	Logger            *slog.Logger
}

// RunActive runs active while this process holds lease cfg.Name, and waits
// as a standby otherwise, until ctx ends. When the lease is lost or runs
// out (the database unreachable for too long), active's context is
// cancelled; once it returns the process is a standby again. An error
// from active ends RunActive with it. On return the lease is released, so
// a standby takes over at once.
func RunActive(ctx context.Context, cfg ActiveConfig, active func(ctx context.Context) error) error {
	if cfg.TTL <= 0 {
		cfg.TTL = LeaseTTL
	}
	if cfg.Renew <= 0 {
		cfg.Renew = LeaseRenew
	}
	if cfg.Retry <= 0 {
		cfg.Retry = 2 * time.Second
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	l := NewLease(cfg.Store, cfg.Name, cfg.Holder, cfg.TTL, cfg.Info)
	standbyLogged := false
	for {
		ok, err := l.Acquire(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			log.Warn("cannot reach the database to take the lease", "lease", cfg.Name, "err", err)
		}
		if !ok {
			if !standbyLogged {
				log.Info("standby: another process is active", "lease", cfg.Name)
				standbyLogged = true
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(cfg.Retry):
			}
			continue
		}
		standbyLogged = false
		log.Info("active", "lease", cfg.Name, "epoch", l.Epoch())
		err = holdActive(ctx, l, cfg, log, active)
		relCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = l.Release(relCtx)
		cancel()
		if err != nil || ctx.Err() != nil {
			return err
		}
	}
}

// holdActive runs active, renewing the lease, until one of them ends.
func holdActive(ctx context.Context, l *Lease, cfg ActiveConfig, log *slog.Logger, active func(ctx context.Context) error) error {
	actx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- active(actx) }()
	t := time.NewTicker(cfg.Renew)
	defer t.Stop()
	check := time.NewTicker(time.Second)
	defer check.Stop()
	for {
		select {
		case err := <-done:
			if actx.Err() != nil && ctx.Err() == nil {
				return nil // stopped because the lease went
			}
			return err
		case <-t.C:
			if _, err := l.Acquire(ctx); errors.Is(err, ErrLost) {
				log.Error("another process took the lease over; standing by", "lease", cfg.Name)
				cancel()
			} else if err != nil {
				log.Warn("cannot renew the lease", "lease", cfg.Name, "err", err)
			}
		case <-check.C:
			if !l.Valid() && actx.Err() == nil {
				log.Error("the lease ran out (database unreachable); standing by", "lease", cfg.Name)
				cancel()
			}
		}
	}
}
