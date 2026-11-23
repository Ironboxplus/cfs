package core_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Ironboxplus/cfs/core"
	"github.com/Ironboxplus/cfs/internal/testutil"
)

// A writer that handed the lease back while idle and finds, when it needs the
// lease again, its own released lease at the epoch its index records, knows that
// nobody wrote in between (anyone else would have written a lease with a higher
// epoch first). It writes the held lease and goes on: the one listing of the
// lease directory, one put and one remove, and no listing of the log, the
// checkpoints, the packs or the root. On a drive that answers one call a second
// those listings were most of the 15 seconds a first save after a pause took.
func TestLeaseRetakeAfterIdleHandBackTouchesOnlyTheLease(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	st, meter := testutil.Stacked(testutil.LocalStore(t, drive), aspectOpts())
	cfg := testutil.FastConfig(t.TempDir())
	cfg.LeaseTTL = 30 * time.Second
	cfg.LeaseIdle = 300 * time.Millisecond
	v, err := core.Open(ctx, st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close(ctx)
	if _, err := v.Put(ctx, "a.txt", strings.NewReader("one"), 3, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := v.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the idle volume hands the lease back", 10*time.Second, func() bool {
		l, _ := readLeaseFile(t, drive)
		return l.Released && v.ReadOnly()
	})
	epoch := v.Epoch()

	meter.Reset()
	if err := v.TakeLease(ctx); err != nil {
		t.Fatal(err)
	}
	s := meter.Snapshot()
	if s.Calls["list"] != 1 || s.Calls["put"] != 1 || s.Calls["remove"] != 1 || s.Total != 3 {
		t.Fatalf("taking the lease again after an idle hand-back: %s, want 1 list (the lease directory), 1 put, 1 remove and nothing else", s)
	}
	if v.Epoch() != epoch {
		t.Fatalf("epoch %d after taking the lease again, was %d", v.Epoch(), epoch)
	}
	if l, _ := readLeaseFile(t, drive); l.Released || l.Epoch != epoch {
		t.Fatalf("the lease on the drive after the retake: %+v", l)
	}
	if _, err := v.Put(ctx, "b.txt", strings.NewReader("two"), 3, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := v.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := readAllVol(v, "a.txt"); err != nil || string(got) != "one" {
		t.Fatalf("a.txt after the retake: %q %v", got, err)
	}
}

// When another writer has held the lease in between and written, the same
// volume must not take the short way: it reads everything the other wrote, and
// its epoch is the other's plus one.
func TestLeaseRetakeAfterAnotherWriterCatchesUpFully(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	a, err := openAt(t, drive, t.TempDir(), func(c *core.Config) { c.LeaseIdle = 300 * time.Millisecond })
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close(ctx)
	if _, err := a.Put(ctx, "a.txt", strings.NewReader("from a"), 6, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "A hands the lease back", 10*time.Second, func() bool {
		l, _ := readLeaseFile(t, drive)
		return l.Released && a.ReadOnly()
	})

	b, err := openAt(t, drive, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(ctx, "b.txt", strings.NewReader("from b"), 6, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	other := b.Epoch()
	if other <= a.Epoch() {
		t.Fatalf("B took epoch %d, not above A's %d", other, a.Epoch())
	}
	if err := b.Close(ctx); err != nil {
		t.Fatal(err)
	}

	if err := a.TakeLease(ctx); err != nil {
		t.Fatal(err)
	}
	if a.Epoch() != other+1 {
		t.Fatalf("A's epoch after B's tenure: %d, want %d", a.Epoch(), other+1)
	}
	if got, err := readAllVol(a, "b.txt"); err != nil || string(got) != "from b" {
		t.Fatalf("what B wrote, read by A after taking the lease: %q %v", got, err)
	}
	if got, err := readAllVol(a, "a.txt"); err != nil || string(got) != "from a" {
		t.Fatalf("a.txt: %q %v", got, err)
	}
}
