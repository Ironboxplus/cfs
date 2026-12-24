package core_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ironboxplus/cfs/aspect"
	"github.com/Ironboxplus/cfs/core"
	"github.com/Ironboxplus/cfs/internal/testutil"
	"github.com/Ironboxplus/cfs/store"
)

// pattern is deterministic pseudo-random content with random access, so huge
// files can be verified without keeping a reference copy.
type pattern struct {
	seed uint64
	pos  int64
	size int64
}

func splitmix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (p *pattern) fill(b []byte, off int64) {
	for i := 0; i < len(b); {
		pos := off + int64(i)
		w := splitmix(p.seed ^ uint64(pos>>3))
		var tmp [8]byte
		binary.LittleEndian.PutUint64(tmp[:], w)
		n := copy(b[i:], tmp[pos&7:])
		i += n
	}
}

func (p *pattern) Read(b []byte) (int, error) {
	if p.pos >= p.size {
		return 0, io.EOF
	}
	if int64(len(b)) > p.size-p.pos {
		b = b[:p.size-p.pos]
	}
	p.fill(b, p.pos)
	p.pos += int64(len(b))
	return len(b), nil
}

func (p *pattern) sum() string {
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for off := int64(0); off < p.size; off += int64(len(buf)) {
		n := min(int64(len(buf)), p.size-off)
		p.fill(buf[:n], off)
		h.Write(buf[:n])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func hashStream(r io.Reader) (string, int64, error) {
	h := sha256.New()
	n, err := io.Copy(h, r)
	return hex.EncodeToString(h.Sum(nil)), n, err
}

// bigVolume opens a volume on st with a 64 KiB threshold: a few MiB exercise what
// 8 MiB / GiB files would.
func bigVolume(t *testing.T, st store.Store, transfers int) (*core.Volume, *aspect.Meter) {
	s, m := testutil.Stacked(st, aspect.Options{Gate: aspect.GateOpts{MetaInflight: 1, Transfers: transfers}})
	cfg := testutil.FastConfig(t.TempDir())
	cfg.Threshold = 64 << 10
	v, err := core.Open(context.Background(), s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { v.Close(context.Background()) })
	return v, m
}

func testBigFile(t *testing.T, size int64, mkStore func(t *testing.T, drive string) store.Store) {
	if testing.Short() {
		t.Skip("big files skipped in -short mode")
	}
	drive := t.TempDir()
	v, m := bigVolume(t, mkStore(t, drive), 8)
	ctx := context.Background()
	src := &pattern{seed: 0xC0FFEE + uint64(size), size: size}
	want := src.sum()
	t0 := time.Now()
	e, err := v.Put(ctx, "huge/file.bin", src, size, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	up := time.Since(t0)
	if e.Packed || e.Size != size {
		t.Fatalf("entry: %+v", e)
	}
	// 1:1 on the drive at its own path.
	if fi, err := os.Stat(filepath.Join(drive, "huge", "file.bin")); err != nil || fi.Size() != size {
		t.Fatalf("object on the drive: %v", err)
	}
	t0 = time.Now()
	rc, err := v.Open(ctx, "huge/file.bin", 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	got, n, err := hashStream(rc)
	rc.Close()
	if err != nil || n != size || got != want {
		t.Fatalf("full read: n=%d err=%v hash ok=%v", n, err, got == want)
	}
	down := time.Since(t0)
	// Random ranges, including ones that straddle chunk boundaries.
	rng := rand.New(rand.NewPCG(1, 2))
	chunk := int64(256 << 10) // offsets around multiples of this
	offs := []int64{0, chunk - 7, chunk, 2*chunk + 11, size - 100, size - chunk - 5}
	for i := 0; i < 12; i++ {
		offs = append(offs, rng.Int64N(size-1))
	}
	ref := &pattern{seed: src.seed, size: size}
	for _, off := range offs {
		ln := int64(1 + rng.IntN(600<<10))
		if off+ln > size {
			ln = size - off
		}
		rc, err := v.Open(ctx, "huge/file.bin", off, ln)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(rc)
		rc.Close()
		w := make([]byte, ln)
		ref.fill(w, off)
		if err != nil || !bytes.Equal(b, w) {
			t.Fatalf("range %d+%d differs: %v", off, ln, err)
		}
	}
	s := m.Snapshot()
	t.Logf("%d MiB: upload %v (%.0f MiB/s), full read %v (%.0f MiB/s)", size>>20, up, float64(size>>20)/up.Seconds(), down, float64(size>>20)/down.Seconds())
	t.Logf("underlying: %s", s)
	if s.PeakMeta > 1 || s.PeakTransfer > 8 {
		t.Errorf("in-flight peaks exceed limits: %s", s)
	}
	// (That one read is one ranged request is checked in TestReadBigFileIsOneRangeAndStartsAtOnce.)
}

func localStoreFn(t *testing.T, drive string) store.Store { return testutil.LocalStore(t, drive) }

func davStoreFn(t *testing.T, drive string) store.Store {
	url, _ := testutil.WebDAVServer(t, drive)
	return testutil.WebDAVStore(t, url)
}

func TestBigFile1MiBLocal(t *testing.T)  { testBigFile(t, 1<<20, localStoreFn) }
func TestBigFile4MiBLocal(t *testing.T)  { testBigFile(t, 4<<20, localStoreFn) }
func TestBigFile1MiBWebDAV(t *testing.T) { testBigFile(t, 1<<20, davStoreFn) }
func TestBigFile4MiBWebDAV(t *testing.T) { testBigFile(t, 4<<20, davStoreFn) }

// Files of exactly the threshold and one byte either side, and a file that
// grows across it and shrinks back.
func TestThresholdEdges(t *testing.T) {
	ctx := context.Background()
	drive := t.TempDir()
	v, _ := bigVolume(t, testutil.LocalStore(t, drive), 8)
	const T = 64 << 10
	loose := func(p string) bool {
		_, err := os.Stat(filepath.Join(drive, filepath.FromSlash(p)))
		return err == nil
	}
	put := func(p string, size int) []byte {
		b := randBytes(size)
		if _, err := v.Put(ctx, p, bytes.NewReader(b), int64(size), time.Now()); err != nil {
			t.Fatalf("put %s (%d): %v", p, size, err)
		}
		return b
	}
	check := func(p string, want []byte, wantLarge bool) {
		t.Helper()
		got, err := readAllVol(v, p)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: content wrong (%v)", p, err)
		}
		e, _ := v.Stat(ctx, p)
		if e.Packed == wantLarge {
			t.Fatalf("%s (%d bytes): packed=%v, want large=%v", p, len(want), e.Packed, wantLarge)
		}
		if err := v.Flush(ctx); err != nil { // staged files are on the drive only after this
			t.Fatal(err)
		}
		if loose(p) != wantLarge {
			t.Fatalf("%s (%d bytes): stored loose on the drive = %v, want %v", p, len(want), loose(p), wantLarge)
		}
	}
	for _, c := range []struct {
		size  int
		large bool
	}{{T - 1, false}, {T, true}, {T + 1, true}, {0, false}, {1, false}} {
		p := fmt.Sprintf("edge/f%d", c.size)
		b := put(p, c.size)
		check(p, b, c.large)
	}
	// Grow step by step across the threshold, then shrink back.
	p := "grow/file"
	for _, s := range []struct {
		size  int
		large bool
	}{{1000, false}, {T - 1, false}, {T, true}, {T + 1, true}, {T - 1, true}, {T/2 + 1, true}, {T/2 - 1, false}, {10, false}, {T + 5, true}} {
		b := put(p, s.size)
		check(p, b, s.large)
	}
	rep, err := v.Fsck(ctx, core.FsckOpts{Deep: true})
	if err != nil || !rep.OK() {
		t.Fatalf("fsck: %v %v", err, rep.Problems)
	}
}

// rangedPattern is a RangeOpener over a pattern that counts what is read from it.
type rangedPattern struct {
	seed  uint64
	size  int64
	opens atomic.Int64
	bytes atomic.Int64
}

func (r *rangedPattern) OpenRange(off, n int64) (io.ReadCloser, error) {
	r.opens.Add(1)
	end := r.size
	if n >= 0 {
		end = min(end, off+n)
	}
	return &countedRead{r: &pattern{seed: r.seed, pos: off, size: end}, n: &r.bytes}, nil
}

type countedRead struct {
	r *pattern
	n *atomic.Int64
}

func (c *countedRead) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	c.n.Add(int64(n))
	return n, err
}
func (c *countedRead) Close() error { return nil }

type unreadable struct{ t *testing.T }

func (u unreadable) Read([]byte) (int, error) {
	u.t.Error("the stream was read though the file can be read by range")
	return 0, io.ErrNoProgress
}

func testBigFileRanged(t *testing.T, mkStore func(t *testing.T, drive string) store.Store) {
	drive := t.TempDir()
	v, _ := bigVolume(t, mkStore(t, drive), 4)
	ctx := context.Background()

	// A large file the caller can read by range: the stream is never read, and the
	// drive gets the file once, from the range reader.
	const size = 1 << 20
	src := &pattern{seed: 0xBEEF, size: size}
	rp := &rangedPattern{seed: src.seed, size: size}
	e, err := v.PutWith(ctx, "big.bin", unreadable{t}, core.PutOpts{Size: size, SHA1: "", Ranged: rp})
	if err != nil {
		t.Fatal(err)
	}
	if e.Packed || e.Size != size {
		t.Fatalf("entry: %+v", e)
	}
	if rp.opens.Load() == 0 || rp.bytes.Load() != size {
		t.Fatalf("read %d bytes in %d opens from the range reader, want %d", rp.bytes.Load(), rp.opens.Load(), size)
	}
	rc, err := v.Open(ctx, "big.bin", 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	got, n, err := hashStream(rc)
	rc.Close()
	if err != nil || n != size || got != src.sum() {
		t.Fatalf("read back: n=%d err=%v hash ok=%v", n, err, got == src.sum())
	}

	// A small file goes into a pack from the stream; the range reader is not used.
	small := &pattern{seed: 7, size: 10 << 10}
	unused := &rangedPattern{seed: 7, size: small.size}
	if _, err := v.PutWith(ctx, "small.bin", &pattern{seed: 7, size: small.size}, core.PutOpts{Size: small.size, Ranged: unused}); err != nil {
		t.Fatal(err)
	}
	if unused.opens.Load() != 0 {
		t.Fatalf("a small file was read by range")
	}

	// An unknown length can't use it either.
	rp2 := &rangedPattern{seed: 9, size: size}
	if _, err := v.PutWith(ctx, "stream.bin", &pattern{seed: 9, size: size}, core.PutOpts{Size: -1, Ranged: rp2}); err != nil {
		t.Fatal(err)
	}
	if rp2.opens.Load() != 0 {
		t.Fatalf("a stream of unknown length was read by range")
	}
	want := (&pattern{seed: 9, size: size}).sum()
	rc, err = v.Open(ctx, "stream.bin", 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	got, n, err = hashStream(rc)
	rc.Close()
	if err != nil || n != size || got != want {
		t.Fatalf("stream read back: n=%d err=%v hash ok=%v", n, err, got == want)
	}
}

func TestBigFileRangedSourceLocal(t *testing.T)  { testBigFileRanged(t, localStoreFn) }
func TestBigFileRangedSourceWebDAV(t *testing.T) { testBigFileRanged(t, davStoreFn) }

type putSpyStore struct {
	store.Store
	mu          sync.Mutex
	absentByKey map[string][]bool
	hook        func(ctx context.Context, p string, src store.Source, o store.PutOpts) (bool, error)
}

func (s *putSpyStore) Put(ctx context.Context, p string, src store.Source, o store.PutOpts) error {
	s.mu.Lock()
	if s.absentByKey == nil {
		s.absentByKey = map[string][]bool{}
	}
	s.absentByKey[p] = append(s.absentByKey[p], o.Absent)
	h := s.hook
	s.mu.Unlock()
	if h != nil {
		handled, err := h(ctx, p, src, o)
		if handled {
			return err
		}
	}
	return s.Store.Put(ctx, p, src, o)
}

func TestBigFileAbsentFlagAndSerialization(t *testing.T) {
	ctx := context.Background()
	base := testutil.LocalStore(t, t.TempDir())
	spy := &putSpyStore{Store: base}
	v, _ := bigVolume(t, spy, 4)

	const sz = 128 << 10
	data1 := bytes.Repeat([]byte("A"), sz)
	data2 := bytes.Repeat([]byte("B"), sz)

	// 1) Brand-new large file in a new directory passes Absent=true.
	if _, err := v.Put(ctx, "fresh/big.bin", bytes.NewReader(data1), sz, time.Now()); err != nil {
		t.Fatalf("first put: %v", err)
	}
	// 2) Overwriting the same large file passes Absent=false.
	if _, err := v.Put(ctx, "fresh/big.bin", bytes.NewReader(data2), sz, time.Now()); err != nil {
		t.Fatalf("overwrite put: %v", err)
	}
	spy.mu.Lock()
	gotFresh := append([]bool(nil), spy.absentByKey["fresh/big.bin"]...)
	spy.mu.Unlock()
	if len(gotFresh) != 2 || !gotFresh[0] || gotFresh[1] {
		t.Fatalf("fresh/big.bin Absent flags = %v, want [true false]", gotFresh)
	}

	// 3) Concurrent writes to the exact same path serialize: first sees Absent=true, second sees Absent=false.
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	spy.mu.Lock()
	spy.hook = func(ctx context.Context, p string, src store.Source, o store.PutOpts) (bool, error) {
		if p == "race/same.bin" && calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return false, nil
	}
	spy.mu.Unlock()

	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, err := v.Put(ctx, "race/same.bin", bytes.NewReader(data1), sz, time.Now())
		errCh <- err
	}()
	<-entered
	go func() {
		defer wg.Done()
		_, err := v.Put(ctx, "race/same.bin", bytes.NewReader(data2), sz, time.Now())
		errCh <- err
	}()
	time.Sleep(30 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent put: %v", err)
		}
	}
	spy.mu.Lock()
	gotRace := append([]bool(nil), spy.absentByKey["race/same.bin"]...)
	spy.mu.Unlock()
	if len(gotRace) != 2 || !gotRace[0] || gotRace[1] {
		t.Fatalf("race/same.bin Absent flags = %v, want [true false]", gotRace)
	}

	// 4) If a Put fails after leaving an orphan on the store, the next retry
	// forgets parent dirCache, sees the orphan, and passes Absent=false.
	var failOrphan atomic.Bool
	failOrphan.Store(true)
	spy.mu.Lock()
	spy.hook = func(ctx context.Context, p string, src store.Source, o store.PutOpts) (bool, error) {
		if p == "orphan/fail.bin" && failOrphan.CompareAndSwap(true, false) {
			if err := base.Put(ctx, p, src, o); err != nil {
				return true, err
			}
			return true, errors.New("dropped response after commit")
		}
		return false, nil
	}
	spy.mu.Unlock()

	// Use a non-seekable reader so aspect.Retry does not mask the failure and
	// the second v.Put exercises putLarge's parent dirCache forget + bigAt check.
	if _, err := v.Put(ctx, "orphan/fail.bin", struct{ io.Reader }{bytes.NewReader(data1)}, sz, time.Now()); err == nil {
		t.Fatal("expected first orphan put to fail")
	}
	if _, err := v.Put(ctx, "orphan/fail.bin", bytes.NewReader(data2), sz, time.Now()); err != nil {
		t.Fatalf("retry orphan put: %v", err)
	}
	spy.mu.Lock()
	gotOrphan := append([]bool(nil), spy.absentByKey["orphan/fail.bin"]...)
	spy.mu.Unlock()
	if len(gotOrphan) != 2 || !gotOrphan[0] || gotOrphan[1] {
		t.Fatalf("orphan/fail.bin Absent flags = %v, want [true false]", gotOrphan)
	}
}
