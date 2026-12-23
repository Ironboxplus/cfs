package core_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ironboxplus/cfs/core"
	"github.com/Ironboxplus/cfs/internal/testutil"
	"github.com/Ironboxplus/cfs/store"
)

func writeRounds(t *testing.T, v *core.Volume, want map[string][]byte, prefix string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		for p, d := range putMany(t, v, fmt.Sprintf("%s%d", prefix, i), 5) {
			want[p] = d
		}
		if err := v.Flush(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

// MaintainLog writes a checkpoint only when a segment came after the newest one
// on the drive.
func TestLogMaintainWritesNoCheckpointWithoutNewSegments(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	v, _ := openCounting(t, drive, t.TempDir(), func(c *core.Config) { c.CheckpointEvery = -1 })
	defer v.Close(ctx)
	want := map[string][]byte{}
	writeRounds(t, v, want, "a", 6)

	first, err := v.MaintainLog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !first.CheckpointWritten || driveCount(t, drive, "ckpt") != 1 {
		t.Fatalf("first maintain: %+v, %d checkpoints", first, driveCount(t, drive, "ckpt"))
	}
	for i := 0; i < 2; i++ {
		again, err := v.MaintainLog(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if again.CheckpointWritten || again.CheckpointSeq != first.CheckpointSeq || driveCount(t, drive, "ckpt") != 1 {
			t.Fatalf("maintain #%d with nothing new: %+v, %d checkpoints (first %+v)", i+2, again, driveCount(t, drive, "ckpt"), first)
		}
	}
	writeRounds(t, v, want, "b", 2)
	next, err := v.MaintainLog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !next.CheckpointWritten || next.CheckpointSeq <= first.CheckpointSeq || driveCount(t, drive, "ckpt") != 2 {
		t.Fatalf("maintain after new writes: %+v, %d checkpoints", next, driveCount(t, drive, "ckpt"))
	}
	t.Logf("first %+v, with nothing new: no checkpoint (1 on the drive), after new writes %+v (2 on the drive)", first, next)
}

// A checkpoint upload that fails does not stop the cleanup: the checkpoint that
// is already on the drive and older than the safety time covers the segments. A
// checkpoint superseded by a newer one is deleted once that is old enough, and a
// fresh volume then opens with one checkpoint and reads every file.
func TestLogMaintainCleansWhenTheCheckpointUploadFails(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	v, oc := openCounting(t, drive, t.TempDir(), func(c *core.Config) {
		c.CheckpointEvery = -1
		c.CleanupSafety = 300 * time.Millisecond
	})
	defer v.Close(ctx)
	want := map[string][]byte{}
	writeRounds(t, v, want, "a", 6)
	first, err := v.MaintainLog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	segsAfterFirst := driveCount(t, drive, "log")
	time.Sleep(500 * time.Millisecond) // the checkpoint is now older than the margin

	writeRounds(t, v, want, "b", 3)
	segsBefore := driveCount(t, drive, "log")
	oc.failCkptPut.Store(true)
	failed, err := v.MaintainLog(ctx)
	if err == nil {
		t.Fatal("maintain did not report the failed checkpoint upload")
	}
	if failed.CheckpointWritten || failed.SegmentsDeleted == 0 {
		t.Fatalf("failed maintain: %+v", failed)
	}
	segsAfter := driveCount(t, drive, "log")
	if segsAfter != segsBefore-failed.SegmentsDeleted || segsAfter >= segsBefore {
		t.Fatalf("segments %d before, %d after, report %+v", segsBefore, segsAfter, failed)
	}
	if driveCount(t, drive, "ckpt") != 1 {
		t.Fatalf("%d checkpoints after the failed upload", driveCount(t, drive, "ckpt"))
	}
	t.Logf("first checkpoint at %d with %d segments; upload refused: %d segments before, %d after (%d deleted), error %v",
		first.CheckpointSeq, segsAfterFirst, segsBefore, segsAfter, failed.SegmentsDeleted, err)

	oc.failCkptPut.Store(false)
	second, err := v.MaintainLog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !second.CheckpointWritten || driveCount(t, drive, "ckpt") != 2 {
		t.Fatalf("maintain after the drive recovered: %+v, %d checkpoints", second, driveCount(t, drive, "ckpt"))
	}
	time.Sleep(500 * time.Millisecond)
	last, err := v.MaintainLog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if last.CheckpointWritten || last.CheckpointsDeleted != 1 || last.DeletesFailed != 0 {
		t.Fatalf("last maintain: %+v", last)
	}
	if c, s := driveCount(t, drive, "ckpt"), driveCount(t, drive, "log"); c != 1 || s != 0 {
		t.Fatalf("drive has %d checkpoints and %d segments, want 1 and 0", c, s)
	}
	t.Logf("last maintain: %+v; drive: 1 checkpoint, 0 segments", last)

	fresh, fc := openCounting(t, drive, t.TempDir(), nil)
	defer fresh.Close(ctx)
	checkFiles(t, fresh, want)
	if fc.ckptReads.Load() != 1 || fc.segReads.Load() != 0 {
		t.Errorf("a fresh volume read %d checkpoints and %d segments, want 1 and 0", fc.ckptReads.Load(), fc.segReads.Load())
	}
	rep, err := fresh.Fsck(ctx, core.FsckOpts{})
	if err != nil {
		t.Fatal(err)
	}
	if !rep.OK() {
		t.Fatalf("fsck: %v", rep.Problems)
	}
}

type cleanLogHookStore struct {
	store.Store
	mu          sync.Mutex
	removes     []string
	onLogRemove func(path string)
}

func (s *cleanLogHookStore) Remove(ctx context.Context, p string) error {
	if strings.HasPrefix(p, core.CtlDir+"/log/") {
		s.mu.Lock()
		s.removes = append(s.removes, p)
		hook := s.onLogRemove
		s.mu.Unlock()
		if hook != nil {
			hook(p)
		}
	}
	return s.Store.Remove(ctx, p)
}

func (s *cleanLogHookStore) takeRemoves() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := append([]string(nil), s.removes...)
	s.removes = nil
	return out
}

// Closing a volume or handing back its idle lease writes the checkpoint so the
// next open stays cheap, but must not synchronously delete old log segments:
// on a rate-limited cloud drive with hundreds of segments, doing so blocks
// shutdown or storage reload for tens of minutes.
func TestLogMaintainCloseAndHandBackSkipOldLogCleanup(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	state := t.TempDir()
	v, _ := openCounting(t, drive, state, func(c *core.Config) {
		c.CheckpointEvery = 100
		c.CleanupSafety = time.Hour
	})
	want := map[string][]byte{}
	writeRounds(t, v, want, "a", 4)
	if _, err := v.MaintainLog(ctx); err != nil {
		t.Fatal(err)
	}
	if driveCount(t, drive, "ckpt") != 1 {
		t.Fatalf("checkpoints after first maintain: %d, want 1", driveCount(t, drive, "ckpt"))
	}
	ageCheckpoints(t, drive, 2*time.Hour)

	// New writes make Close write a checkpoint, while the older checkpoint is
	// already past CleanupSafety so cleanLog would delete the old segments if
	// Close called it.
	writeRounds(t, v, want, "b", 2)
	segsBeforeClose := driveCount(t, drive, "log")
	if segsBeforeClose < 4 {
		t.Fatalf("segments before Close: %d, want >= 4", segsBeforeClose)
	}
	if err := v.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := driveCount(t, drive, "ckpt"); got != 2 {
		t.Fatalf("checkpoints after Close: %d, want 2 (Close must still write a checkpoint)", got)
	}
	if got := driveCount(t, drive, "log"); got != segsBeforeClose {
		t.Fatalf("Close deleted old log segments: %d -> %d, want no cleanup during Close", segsBeforeClose, got)
	}

	// Idle hand-back follows the same rule: write a checkpoint if needed, skip
	// deleting old log segments.
	v2, _ := openCounting(t, drive, state, func(c *core.Config) {
		c.CheckpointEvery = 100
		c.CleanupSafety = time.Hour
		c.LeaseIdle = 800 * time.Millisecond
	})
	defer v2.Close(ctx)
	writeRounds(t, v2, want, "c", 1)
	segsBeforeHandBack := driveCount(t, drive, "log")
	waitFor(t, "idle hand-back completes", 10*time.Second, func() bool {
		return v2.ReadOnly()
	})
	if got := driveCount(t, drive, "ckpt"); got < 3 {
		t.Fatalf("checkpoints after idle hand-back: %d, want >= 3", got)
	}
	if got := driveCount(t, drive, "log"); got != segsBeforeHandBack {
		t.Fatalf("idle hand-back deleted old log segments: %d -> %d, want no cleanup during hand-back", segsBeforeHandBack, got)
	}

	// Explicit MaintainLog still cleans the covered segments.
	rep, err := v2.MaintainLog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rep.SegmentsDeleted == 0 {
		t.Fatalf("explicit MaintainLog deleted 0 segments: %+v", rep)
	}
}

// ageCheckpoints backdates every checkpoint file on drive so cleanLog treats
// it as older than CleanupSafety deterministically without sleeping.
func ageCheckpoints(t *testing.T, drive string, age time.Duration) {
	t.Helper()
	dir := filepath.Join(drive, ".cfs", "ckpt")
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read ckpt dir: %v", err)
	}
	if len(ents) == 0 {
		t.Fatal("expected at least one checkpoint file to age")
	}
	past := time.Now().Add(-age)
	for _, e := range ents {
		if err := os.Chtimes(filepath.Join(dir, e.Name()), past, past); err != nil {
			t.Fatalf("chtimes %s: %v", e.Name(), err)
		}
	}
}

// cleanLog stops as soon as its context is canceled instead of hammering every
// remaining segment, and two concurrent cleanLog calls serialize so they never
// race to delete the same segments twice.
func TestLogMaintainCleanLogStopsOnCancelAndSerializesConcurrentRuns(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	hookSt := &cleanLogHookStore{Store: testutil.LocalStore(t, drive)}
	opts := aspectOpts()
	opts.Gate.MetaInflight = 4
	st, _ := testutil.Stacked(hookSt, opts)
	cfg := testutil.FastConfig(t.TempDir())
	cfg.Threshold = 64 << 10
	cfg.CheckpointEvery = -1
	cfg.CleanupSafety = time.Hour
	v, err := core.Open(ctx, st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close(ctx)

	want := map[string][]byte{}
	writeRounds(t, v, want, "a", 6)
	if _, err := v.MaintainLog(ctx); err != nil {
		t.Fatal(err)
	}
	if driveCount(t, drive, "log") < 6 {
		t.Fatalf("expected >= 6 segments, got %d", driveCount(t, drive, "log"))
	}
	ageCheckpoints(t, drive, 2*time.Hour)

	// 1) Cancellation stops cleanLog right away and reports context.Canceled.
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	hookSt.takeRemoves()
	hookSt.mu.Lock()
	hookSt.onLogRemove = func(string) { cancel() }
	hookSt.mu.Unlock()
	_, err = v.MaintainLog(cancelCtx)
	hookSt.mu.Lock()
	hookSt.onLogRemove = nil
	hookSt.mu.Unlock()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("MaintainLog after cancel: err = %v, want context.Canceled", err)
	}
	if got := len(hookSt.takeRemoves()); got != 1 {
		t.Fatalf("cleanLog after ctx cancel made %d Remove calls, want 1", got)
	}

	// 2) Concurrent cleanLog runs serialize and never issue duplicate deletes,
	//    and a waiter whose ctx expires returns promptly without waiting for the holder.
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	hookSt.mu.Lock()
	hookSt.onLogRemove = func(string) {
		once.Do(func() {
			close(entered)
			<-release
		})
	}
	hookSt.mu.Unlock()

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := v.MaintainLog(ctx)
		errs <- err
	}()
	<-entered

	// Waiter with a short timeout must abort instead of hanging behind cleanLog.
	waitCtx, waitCancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer waitCancel()
	waitDone := make(chan error, 1)
	go func() {
		_, werr := v.MaintainLog(waitCtx)
		waitDone <- werr
	}()
	select {
	case werr := <-waitDone:
		if !errors.Is(werr, context.DeadlineExceeded) {
			close(release)
			wg.Wait()
			t.Fatalf("concurrent MaintainLog waiter: err = %v, want context.DeadlineExceeded", werr)
		}
	case <-time.After(500 * time.Millisecond):
		close(release)
		wg.Wait()
		<-waitDone
		t.Fatalf("concurrent MaintainLog waiter blocked on cleanMu ignoring ctx timeout")
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := v.MaintainLog(ctx)
		errs <- err
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent MaintainLog: %v", err)
		}
	}
	removes := hookSt.takeRemoves()
	seen := map[string]int{}
	for _, p := range removes {
		seen[p]++
		if seen[p] > 1 {
			t.Fatalf("segment %s was deleted %d times by concurrent cleanLog runs", p, seen[p])
		}
	}
}

// Close aborts an in-progress cleanLog pass immediately instead of waiting for
// hundreds of remaining log deletions to finish.
func TestLogMaintainCloseStopsActiveCleanLog(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	hookSt := &cleanLogHookStore{Store: testutil.LocalStore(t, drive)}
	opts := aspectOpts()
	opts.Gate.MetaInflight = 4
	st, _ := testutil.Stacked(hookSt, opts)
	cfg := testutil.FastConfig(t.TempDir())
	cfg.Threshold = 64 << 10
	cfg.CheckpointEvery = -1
	cfg.CleanupSafety = time.Hour
	v, err := core.Open(ctx, st, cfg)
	if err != nil {
		t.Fatal(err)
	}

	want := map[string][]byte{}
	writeRounds(t, v, want, "c", 6)
	if _, err := v.MaintainLog(ctx); err != nil {
		t.Fatal(err)
	}
	if driveCount(t, drive, "log") < 6 {
		t.Fatalf("expected >= 6 segments before Close test, got %d", driveCount(t, drive, "log"))
	}
	ageCheckpoints(t, drive, 2*time.Hour)

	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	hookSt.takeRemoves()
	hookSt.mu.Lock()
	hookSt.onLogRemove = func(string) {
		once.Do(func() {
			close(entered)
			<-release
		})
	}
	hookSt.mu.Unlock()

	doneMaintain := make(chan error, 1)
	go func() {
		_, err := v.MaintainLog(ctx)
		doneMaintain <- err
	}()
	<-entered

	doneClose := make(chan error, 1)
	go func() {
		doneClose <- v.Close(ctx)
	}()
	// Give Close a moment to set closing before releasing the single in-flight Remove.
	time.Sleep(50 * time.Millisecond)
	close(release)

	if err := <-doneClose; err != nil {
		t.Fatalf("Close: %v", err)
	}
	<-doneMaintain
	if got := len(hookSt.takeRemoves()); got != 1 {
		t.Fatalf("cleanLog kept deleting after Close started: %d Remove calls, want 1", got)
	}
}

// Checkpoint on an empty volume (no log segments allocated yet) must not
// underflow next_seq - 1 into MaxUint64 and lock out all future replay.
func TestLogMaintainCheckpointOnEmptyVolumeDoesNotUnderflow(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	st := testutil.LocalStore(t, drive)
	cfg := testutil.FastConfig(t.TempDir())
	cfg.Threshold = 64 << 10
	cfg.CheckpointEvery = -1
	v, err := core.Open(ctx, st, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer v.Close(ctx)
	// Make it a writer via a large file (does not allocate a log segment) or mkdir-free path.
	big := bytes.Repeat([]byte("B"), int(cfg.Threshold)+1024)
	if _, err := v.Put(ctx, "large.bin", bytes.NewReader(big), int64(len(big)), time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := v.Checkpoint(ctx); err != nil {
		t.Fatalf("Checkpoint on volume without log segments: %v", err)
	}
	if ents, err := os.ReadDir(filepath.Join(drive, ".cfs", "ckpt")); err == nil && len(ents) > 0 {
		for _, e := range ents {
			if strings.Contains(e.Name(), "18446744073709551615") {
				t.Fatalf("underflowed checkpoint written: %s", e.Name())
			}
		}
	}
	// Subsequent small file must survive a fresh rebuild from the drive.
	small := []byte("hello after empty checkpoint")
	if _, err := v.Put(ctx, "small.txt", bytes.NewReader(small), int64(len(small)), time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := v.Close(ctx); err != nil {
		t.Fatal(err)
	}
	v2, err := core.Open(ctx, st, testutil.FastConfig(t.TempDir()))
	if err != nil {
		t.Fatalf("reopen after empty checkpoint: %v", err)
	}
	defer v2.Close(ctx)
	rc, err := v2.Open(ctx, "small.txt", 0, -1)
	if err != nil {
		t.Fatalf("small.txt lost after reopen: %v", err)
	}
	got, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(got, small) {
		t.Fatalf("small.txt content = %q, want %q", got, small)
	}
}
