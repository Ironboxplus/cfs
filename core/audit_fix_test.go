package core_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ironboxplus/cfs/core"
	"github.com/Ironboxplus/cfs/internal/testutil"
	"github.com/Ironboxplus/cfs/store"
)

type failNewestSegStore struct {
	store.Store
	target atomic.Value // string segment filename
	fail   atomic.Bool
	hits   atomic.Int32
}

func (s *failNewestSegStore) Open(ctx context.Context, p string, off, n int64) (io.ReadCloser, error) {
	if s.fail.Load() {
		if tgt, _ := s.target.Load().(string); tgt != "" && strings.HasSuffix(p, "/"+tgt) {
			s.hits.Add(1)
			return nil, errors.New("simulated transient 502")
		}
	}
	return s.Store.Open(ctx, p, off, n)
}

// A transient read error on the newest log segment during catch-up must fail
// Open and keep the segment intact instead of deleting it as corrupt.
func TestUnreadableSegmentTransientReadErrorInCatchUpIsKept(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	base := testutil.LocalStore(t, drive)

	cfg1 := testutil.FastConfig(t.TempDir())
	cfg1.CheckpointEvery = -1
	v1, err := core.Open(ctx, base, cfg1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v1.Put(ctx, "a.txt", bytes.NewReader([]byte("alpha")), 5, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := v1.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := v1.Put(ctx, "b.txt", bytes.NewReader([]byte("beta")), 4, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := v1.Close(ctx); err != nil {
		t.Fatal(err)
	}

	ents, err := os.ReadDir(filepath.Join(drive, ".cfs", "log"))
	if err != nil || len(ents) < 2 {
		t.Fatalf("expected >= 2 log segments, got %d (%v)", len(ents), err)
	}
	newest := ents[len(ents)-1].Name()
	newestPath := filepath.Join(drive, ".cfs", "log", newest)

	ft := &failNewestSegStore{Store: base}
	ft.target.Store(newest)
	ft.fail.Store(true)

	cfg2 := testutil.FastConfig(t.TempDir())
	cfg2.CheckpointEvery = -1
	v2, err := core.Open(ctx, ft, cfg2)
	if err == nil {
		_, perr := v2.Put(ctx, "c.txt", bytes.NewReader([]byte("gamma")), 5, time.Now())
		_ = v2.Close(ctx)
		t.Fatalf("Open succeeded despite transient read error on newest segment %s (hits=%d, put err=%v)", newest, ft.hits.Load(), perr)
	}
	if ft.hits.Load() == 0 {
		t.Fatalf("test never hit the injected read error on %s", newest)
	}
	if _, statErr := os.Stat(newestPath); statErr != nil {
		t.Fatalf("newest valid log segment %s was deleted on transient network error: %v", newest, statErr)
	}

	// Once the network recovers, opening must replay b.txt cleanly.
	ft.fail.Store(false)
	v3, err := core.Open(ctx, ft, testutil.FastConfig(t.TempDir()))
	if err != nil {
		t.Fatalf("reopen after transient error cleared: %v", err)
	}
	defer v3.Close(ctx)
	rc, err := v3.Open(ctx, "b.txt", 0, -1)
	if err != nil {
		t.Fatalf("b.txt missing after transient error cleared: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if string(got) != "beta" {
		t.Fatalf("b.txt = %q, want beta", got)
	}
}

type blockingPutStore struct {
	store.Store
	target  string
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingPutStore) Put(ctx context.Context, p string, src store.Source, o store.PutOpts) error {
	if p == b.target {
		b.once.Do(func() { close(b.entered) })
		<-b.release
	}
	return b.Store.Put(ctx, p, src, o)
}

// Close must wait for an in-flight writer holding holdMu before releasing the
// lease and closing the SQLite index.
func TestLeaseCloseWaitsForInFlightWriter(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	bs := &blockingPutStore{
		Store:   testutil.LocalStore(t, drive),
		target:  "big.bin",
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	cfg := testutil.FastConfig(t.TempDir())
	cfg.Threshold = 64 << 10
	cfg.CheckpointEvery = -1
	v, err := core.Open(ctx, bs, cfg)
	if err != nil {
		t.Fatal(err)
	}

	big := bytes.Repeat([]byte("Z"), int(cfg.Threshold)+1024)
	putErr := make(chan error, 1)
	go func() {
		_, err := v.Put(ctx, "big.bin", bytes.NewReader(big), int64(len(big)), time.Now())
		putErr <- err
	}()
	<-bs.entered

	closeErr := make(chan error, 1)
	go func() {
		closeErr <- v.Close(ctx)
	}()

	select {
	case err := <-closeErr:
		close(bs.release)
		<-putErr
		t.Fatalf("Close returned (%v) while in-flight Put was still running", err)
	case <-time.After(150 * time.Millisecond):
	}

	close(bs.release)
	if err := <-putErr; err != nil {
		t.Fatalf("in-flight Put failed during Close: %v", err)
	}
	if err := <-closeErr; err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

// Opening a big file with off > 0 and a huge length (e.g. MaxInt64) must not
// overflow off+n into a negative end offset and return empty bytes.
func TestReadLargeLengthDoesNotOverflow(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	cfg := testutil.FastConfig(t.TempDir())
	cfg.Threshold = 64 << 10
	cfg.CheckpointEvery = -1
	v, err := core.Open(ctx, testutil.LocalStore(t, drive), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close(ctx)

	big := bytes.Repeat([]byte("A"), int(cfg.Threshold)+1024)
	if _, err := v.Put(ctx, "overflow.bin", bytes.NewReader(big), int64(len(big)), time.Now()); err != nil {
		t.Fatal(err)
	}
	rc, err := v.Open(ctx, "overflow.bin", 10, math.MaxInt64)
	if err != nil {
		t.Fatalf("Open with large n: %v", err)
	}
	got, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if want := len(big) - 10; len(got) != want {
		t.Fatalf("read %d bytes, want %d", len(got), want)
	}
}
