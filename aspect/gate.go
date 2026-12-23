// Package aspect holds the cross-cutting concerns of cfs as Store decorators.
// Nothing here is known to core: in-flight limits (gate), retry, call metering
// and log redaction all wrap a store.Store.
package aspect

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/Ironboxplus/cfs/store"
)

// Class is a concurrency class. Metadata calls and data transfers have
// separate in-flight limits: a drive rate-limits listing very differently from
// moving bytes.
type Class int

const (
	Meta     Class = iota // List/Stat/Remove/Move/DirMove/Mkdir/Rmdir/SetModTime/Hash
	Transfer              // Put
	Read                  // bounded reads (Open: the body holds the slot until EOF or Close) and the call of OpenStream
)

func (c Class) String() string {
	switch c {
	case Meta:
		return "meta"
	case Read:
		return "read"
	}
	return "transfer"
}

type bgCtxKey struct{}

// WithBackground marks ctx as bulk background work (such as sync jobs or
// internal pack/log maintenance). Foreground calls jump ahead of queued
// background calls when a Gate slot frees up.
func WithBackground(ctx context.Context) context.Context {
	return context.WithValue(ctx, bgCtxKey{}, true)
}

// IsBackground reports whether ctx was marked with WithBackground.
func IsBackground(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(bgCtxKey{}).(bool)
	return v
}

// GateOpts are the in-flight limits. API request rate (QPS) is the business of
// the layer below (OpenList limit_rate); the gate only bounds concurrency.
type GateOpts struct {
	MetaInflight int // default 1
	Transfers    int // uploads, default 8
	// ReadTransfers bounds the open response bodies of ranged reads; default: the
	// value of Transfers. A body holds its slot until it is read to the end or
	// closed, so a slow reader would starve uploads if reads and uploads shared
	// one limit (JuiceFS keeps max-uploads and max-downloads apart for this reason).
	ReadTransfers int
	// IsBackground optionally classifies additional contexts as background work
	// (for example OpenList's lane.IsBackground) in addition to aspect.WithBackground.
	IsBackground func(context.Context) bool
}

func (o *GateOpts) fill() {
	if o.MetaInflight <= 0 {
		o.MetaInflight = 1
	}
	if o.Transfers <= 0 {
		o.Transfers = 8
	}
	if o.ReadTransfers <= 0 {
		o.ReadTransfers = o.Transfers
	}
}

const backgroundShare = 5

type semWaiter struct {
	ch      chan struct{}
	granted bool
	bg      bool
}

type prioSem struct {
	mu       sync.Mutex
	cap      int
	used     int
	fg, bg   []*semWaiter
	fgStreak int
}

func newPrioSem(cap int) *prioSem {
	return &prioSem{cap: cap}
}

func (s *prioSem) acquire(ctx context.Context, bg bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.used < s.cap && len(s.fg) == 0 && len(s.bg) == 0 {
		s.used++
		s.mu.Unlock()
		return nil
	}
	w := &semWaiter{ch: make(chan struct{}), bg: bg}
	if bg {
		s.bg = append(s.bg, w)
	} else {
		s.fg = append(s.fg, w)
	}
	s.mu.Unlock()

	select {
	case <-w.ch:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		if w.granted {
			// A release already transferred a slot to us; release it for the next waiter.
			s.mu.Unlock()
			s.release()
			return ctx.Err()
		}
		if bg {
			s.bg = removeWaiter(s.bg, w)
		} else {
			s.fg = removeWaiter(s.fg, w)
		}
		s.mu.Unlock()
		return ctx.Err()
	}
}

func removeWaiter(q []*semWaiter, target *semWaiter) []*semWaiter {
	for i, w := range q {
		if w == target {
			copy(q[i:], q[i+1:])
			q[len(q)-1] = nil
			return q[:len(q)-1]
		}
	}
	return q
}

func (s *prioSem) release() {
	s.mu.Lock()
	var next *semWaiter
	switch {
	case len(s.fg) > 0 && (len(s.bg) == 0 || s.fgStreak < backgroundShare-1):
		next = s.fg[0]
		copy(s.fg, s.fg[1:])
		s.fg[len(s.fg)-1] = nil
		s.fg = s.fg[:len(s.fg)-1]
		if len(s.bg) > 0 {
			s.fgStreak++
		} else {
			s.fgStreak = 0
		}
	case len(s.bg) > 0:
		next = s.bg[0]
		copy(s.bg, s.bg[1:])
		s.bg[len(s.bg)-1] = nil
		s.bg = s.bg[:len(s.bg)-1]
		s.fgStreak = 0
	default:
		s.used--
		s.fgStreak = 0
	}
	if next != nil {
		next.granted = true
		close(next.ch)
	}
	s.mu.Unlock()
}

type gate struct {
	store.Store
	sem  [3]*prioSem
	isBG func(context.Context) bool
}

// Gate limits the calls reaching s: at most MetaInflight metadata calls and at
// most Transfers uploads and ReadTransfers open read bodies at a time. An upload
// holds its slot until the Put returns; a bounded read body holds its slot from
// Open until the reader is closed (or hits EOF), so those readers must close
// promptly; a stream (OpenStream) holds it during the call only. Foreground
// calls take priority over queued background calls.
func Gate(s store.Store, o GateOpts) store.Store {
	o.fill()
	return &gate{
		Store: s,
		sem: [3]*prioSem{
			newPrioSem(o.MetaInflight), newPrioSem(o.Transfers), newPrioSem(o.ReadTransfers),
		},
		isBG: o.IsBackground,
	}
}

func (g *gate) acquire(ctx context.Context, c Class) error {
	bg := IsBackground(ctx) || (g.isBG != nil && g.isBG(ctx))
	return g.sem[c].acquire(ctx, bg)
}

func (g *gate) release(c Class) { g.sem[c].release() }

func (g *gate) List(ctx context.Context, dir string) ([]store.Entry, error) {
	if err := g.acquire(ctx, Meta); err != nil {
		return nil, err
	}
	defer g.release(Meta)
	return g.Store.List(ctx, dir)
}

func (g *gate) Stat(ctx context.Context, p string) (store.Entry, error) {
	if err := g.acquire(ctx, Meta); err != nil {
		return store.Entry{}, err
	}
	defer g.release(Meta)
	return g.Store.Stat(ctx, p)
}

func (g *gate) Remove(ctx context.Context, p string) error {
	if err := g.acquire(ctx, Meta); err != nil {
		return err
	}
	defer g.release(Meta)
	return g.Store.Remove(ctx, p)
}

func (g *gate) Move(ctx context.Context, src, dst string) error {
	if err := g.acquire(ctx, Meta); err != nil {
		return err
	}
	defer g.release(Meta)
	return g.Store.Move(ctx, src, dst)
}

func (g *gate) DirMove(ctx context.Context, src, dst string) error {
	if err := g.acquire(ctx, Meta); err != nil {
		return err
	}
	defer g.release(Meta)
	return g.Store.DirMove(ctx, src, dst)
}

func (g *gate) Purge(ctx context.Context, dir string) error {
	if err := g.acquire(ctx, Meta); err != nil {
		return err
	}
	defer g.release(Meta)
	return g.Store.Purge(ctx, dir)
}

func (g *gate) Mkdir(ctx context.Context, dir string) error {
	if err := g.acquire(ctx, Meta); err != nil {
		return err
	}
	defer g.release(Meta)
	return g.Store.Mkdir(ctx, dir)
}

func (g *gate) Rmdir(ctx context.Context, dir string) error {
	if err := g.acquire(ctx, Meta); err != nil {
		return err
	}
	defer g.release(Meta)
	return g.Store.Rmdir(ctx, dir)
}

func (g *gate) SetModTime(ctx context.Context, p string, t time.Time) error {
	if err := g.acquire(ctx, Meta); err != nil {
		return err
	}
	defer g.release(Meta)
	return g.Store.SetModTime(ctx, p, t)
}

func (g *gate) Hash(ctx context.Context, p string) (string, error) {
	if err := g.acquire(ctx, Meta); err != nil {
		return "", err
	}
	defer g.release(Meta)
	return g.Store.Hash(ctx, p)
}

func (g *gate) Put(ctx context.Context, p string, src store.Source, o store.PutOpts) error {
	if err := g.acquire(ctx, Transfer); err != nil {
		return err
	}
	defer g.release(Transfer)
	return g.Store.Put(ctx, p, src, o)
}

func (g *gate) Open(ctx context.Context, p string, off, n int64) (io.ReadCloser, error) {
	if err := g.acquire(ctx, Read); err != nil {
		return nil, err
	}
	rc, err := g.Store.Open(ctx, p, off, n)
	if err != nil {
		g.release(Read)
		return nil, err
	}
	return &slotReader{rc: rc, release: func() { g.release(Read) }}, nil
}

// OpenStream takes a read slot for the call only (the link, the connection) and
// gives it back when the call returns: the body is read at the pace of its
// consumer, and a paused client must not keep a slot that bounded reads need.
// (JuiceFS holds its download slot for one bounded block request only,
// pkg/chunk/cached_store.go load.)
func (g *gate) OpenStream(ctx context.Context, p string, off, n int64, want store.Entry) (io.ReadCloser, error) {
	if err := g.acquire(ctx, Read); err != nil {
		return nil, err
	}
	defer g.release(Read)
	return g.Store.OpenStream(ctx, p, off, n, want)
}

// slotReader returns its read slot at EOF or Close, whichever comes first.
type slotReader struct {
	rc      io.ReadCloser
	release func()
	once    sync.Once
}

func (r *slotReader) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	if err != nil {
		r.once.Do(r.release)
	}
	return n, err
}

func (r *slotReader) Close() error {
	err := r.rc.Close()
	r.once.Do(r.release)
	return err
}
