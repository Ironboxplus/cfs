package aspect_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ironboxplus/cfs/aspect"
	"github.com/Ironboxplus/cfs/internal/testutil"
	"github.com/Ironboxplus/cfs/store"
)

func TestGateBoundsEachClassSeparately(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m := aspect.NewMeter(testutil.LocalStore(t, dir))
	g := aspect.Gate(m, aspect.GateOpts{MetaInflight: 1, Transfers: 3, ReadTransfers: 3})
	for i := 0; i < 30; i++ {
		if err := g.Put(ctx, fmt.Sprintf("f%d", i), store.Bytes(make([]byte, 1<<16)), store.PutOpts{Size: 1 << 16}); err != nil {
			t.Fatal(err)
		}
	}
	m.Reset()
	var wg sync.WaitGroup
	for i := 0; i < 60; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			switch i % 3 {
			case 0:
				if _, err := g.List(ctx, ""); err != nil {
					t.Error(err)
				}
			case 1:
				rc, err := g.Open(ctx, fmt.Sprintf("f%d", i%30), 0, -1)
				if err != nil {
					t.Error(err)
					return
				}
				time.Sleep(5 * time.Millisecond) // hold the slot a while
				io.Copy(io.Discard, rc)
				rc.Close()
			case 2:
				if err := g.Put(ctx, fmt.Sprintf("g%d", i), store.Bytes(make([]byte, 1000)), store.PutOpts{Size: 1000}); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	s := m.Snapshot()
	t.Logf("%s", s)
	if s.PeakMeta != 1 {
		t.Errorf("metadata peak %d, want 1", s.PeakMeta)
	}
	if s.PeakRead < 2 || s.PeakRead > 3 {
		t.Errorf("read peak %d, want 2..3", s.PeakRead)
	}
	if s.PeakTransfer > 3 {
		t.Errorf("transfer peak %d, want at most 3", s.PeakTransfer)
	}
}

func TestGateSlotIsReleasedAtEOFAndClose(t *testing.T) {
	ctx := context.Background()
	st := testutil.LocalStore(t, t.TempDir())
	st.Put(ctx, "a", store.Bytes([]byte("hello")), store.PutOpts{Size: 5})
	g := aspect.Gate(st, aspect.GateOpts{ReadTransfers: 1})
	// Reading to EOF frees the slot even if the caller forgets Close.
	rc, err := g.Open(ctx, "a", 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, rc)
	ctx2, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rc2, err := g.Open(ctx2, "a", 0, 2)
	if err != nil {
		t.Fatalf("slot not released at EOF: %v", err)
	}
	// An unread reader holds the slot until Close; a waiter gives up with its context.
	ctx3, cancel3 := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel3()
	if _, err := g.Open(ctx3, "a", 0, 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second open should wait for the slot and time out, got %v", err)
	}
	rc2.Close()
	rc3, err := g.Open(ctx, "a", 0, 2)
	if err != nil {
		t.Fatalf("slot not released at Close: %v", err)
	}
	rc3.Close()
	rc.Close()
}

func TestGateMetadataIsNotBlockedByTransfers(t *testing.T) {
	ctx := context.Background()
	st := testutil.LocalStore(t, t.TempDir())
	st.Put(ctx, "a", store.Bytes([]byte("hello")), store.PutOpts{Size: 5})
	g := aspect.Gate(st, aspect.GateOpts{MetaInflight: 1, ReadTransfers: 1})
	rc, err := g.Open(ctx, "a", 0, 1) // holds the only read slot
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	ctx2, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := g.List(ctx2, ""); err != nil {
		t.Fatalf("a listing must not wait for a running transfer: %v", err)
	}
}

// A reader that stops reading keeps its read slot, and uploads still go on: the
// two classes are counted apart.
func TestGateStalledReaderDoesNotBlockUploads(t *testing.T) {
	ctx := context.Background()
	st := testutil.LocalStore(t, t.TempDir())
	st.Put(ctx, "a", store.Bytes(make([]byte, 1<<16)), store.PutOpts{Size: 1 << 16})
	g := aspect.Gate(st, aspect.GateOpts{Transfers: 1, ReadTransfers: 1})
	rc, err := g.Open(ctx, "a", 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	rc.Read(make([]byte, 10)) // started, then stalled
	ctx2, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := g.Put(ctx2, "b", store.Bytes([]byte("x")), store.PutOpts{Size: 1}); err != nil {
		t.Fatalf("an upload waited for a stalled reader: %v", err)
	}
	ctx3, cancel3 := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel3()
	if _, err := g.Open(ctx3, "a", 0, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a second reader should wait for the read slot, got %v", err)
	}
}

// A stream holds a read slot during the call only, however long its consumer takes.
func TestGateStreamHoldsNoSlotAfterOpen(t *testing.T) {
	ctx := context.Background()
	st := testutil.LocalStore(t, t.TempDir())
	st.Put(ctx, "a", store.Bytes(make([]byte, 1<<16)), store.PutOpts{Size: 1 << 16})
	want, err := st.Stat(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	g := aspect.Gate(st, aspect.GateOpts{ReadTransfers: 1})
	var open []io.ReadCloser
	for i := 0; i < 5; i++ {
		rc, err := g.OpenStream(ctx, "a", 0, -1, want)
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, rc)
	}
	ctx2, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rc, err := g.Open(ctx2, "a", 0, 1)
	if err != nil {
		t.Fatalf("a bounded read waited for open streams: %v", err)
	}
	rc.Close()
	for _, rc := range open {
		rc.Close()
	}
}

func davStack(t *testing.T, attempts int) (store.Store, *aspect.Meter, *testutil.FaultProxy, string) {
	drive := t.TempDir()
	url, _ := testutil.WebDAVServer(t, drive)
	proxy := testutil.NewFaultProxy(t, url)
	st, m := aspect.Stack(testutil.WebDAVStore(t, proxy.URL), aspect.Options{
		Retry: aspect.RetryOpts{Attempts: attempts, Base: 10 * time.Millisecond, Max: 50 * time.Millisecond},
	})
	return st, m, proxy, drive
}

func isMethod(m string) func(*http.Request) bool {
	return func(r *http.Request) bool { return r.Method == m }
}

func TestRetryTransientAndGiveUp(t *testing.T) {
	ctx := context.Background()
	st, m, proxy, _ := davStack(t, 4)
	if err := st.Put(ctx, "a.txt", store.Bytes([]byte("one")), store.PutOpts{Size: 3}); err != nil {
		t.Fatal(err)
	}
	// Three failures then success: within 4 attempts.
	proxy.Add(testutil.Fault{Match: isMethod("PROPFIND"), Kind: testutil.Status, Code: 503, Count: 3})
	m.Reset()
	if _, err := st.List(ctx, ""); err != nil {
		t.Fatalf("list should survive 3 failures: %v", err)
	}
	if n := m.Snapshot().Calls["list"]; n != 4 {
		t.Errorf("expected 4 list attempts, saw %d", n)
	}
	// A definite answer is not retried.
	m.Reset()
	if _, err := st.Stat(ctx, "missing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("stat missing: %v", err)
	}
	if n := m.Snapshot().Calls["stat"]; n != 1 {
		t.Errorf("not-found must not be retried, saw %d attempts", n)
	}
	// Persistent failure gives up after the configured attempts.
	proxy.Add(testutil.Fault{Match: isMethod("PROPFIND"), Kind: testutil.Status, Code: 500, Count: -1})
	m.Reset()
	if _, err := st.List(ctx, ""); err == nil {
		t.Fatal("list should fail while the drive answers 500")
	}
	if n := m.Snapshot().Calls["list"]; n != 4 {
		t.Errorf("expected exactly 4 attempts, saw %d", n)
	}
}

func TestRetryRecognisesUploadThatLanded(t *testing.T) {
	ctx := context.Background()
	st, m, proxy, drive := davStack(t, 4)
	data := []byte(strings.Repeat("x", 5000))
	// rclone's WebDAV client deletes an upload that errored; the network that
	// dropped the answer is down for that clean-up too, so the object stays.
	proxy.Add(testutil.Fault{Match: isMethod("PUT"), Kind: testutil.DropAfter, Count: 1})
	proxy.Add(testutil.Fault{Match: isMethod("DELETE"), Kind: testutil.DropBefore, Count: 1})
	m.Reset()
	// Unique: the name never holds other content, so the object that is there is ours.
	if err := st.Put(ctx, "pack-1", store.Bytes(data), store.PutOpts{Size: int64(len(data)), Unique: true}); err != nil {
		t.Fatalf("put with a dropped answer: %v", err)
	}
	if n := m.Snapshot().Calls["put"]; n != 1 {
		t.Errorf("the landed upload must not be sent again, saw %d puts", n)
	}
	if b, err := os.ReadFile(filepath.Join(drive, "pack-1")); err != nil || string(b) != string(data) {
		t.Fatalf("object on the drive: %v", err)
	}
	// Not Unique and no hash: same size could be older content, so it is uploaded again.
	proxy.Add(testutil.Fault{Match: isMethod("PUT"), Kind: testutil.DropAfter, Count: 1})
	proxy.Add(testutil.Fault{Match: isMethod("DELETE"), Kind: testutil.DropBefore, Count: 1})
	m.Reset()
	if err := st.Put(ctx, "plain", store.Bytes(data), store.PutOpts{Size: int64(len(data))}); err != nil {
		t.Fatal(err)
	}
	if n := m.Snapshot().Calls["put"]; n != 2 {
		t.Errorf("without Unique or a hash the put must be repeated, saw %d puts", n)
	}
}

func TestRetryMutationsAreIdempotent(t *testing.T) {
	ctx := context.Background()
	st, m, proxy, drive := davStack(t, 4)
	st.Put(ctx, "a", store.Bytes([]byte("A")), store.PutOpts{Size: 1})
	st.Put(ctx, "b", store.Bytes([]byte("B")), store.PutOpts{Size: 1})
	proxy.Add(testutil.Fault{Match: isMethod("MOVE"), Kind: testutil.DropAfter, Count: 1})
	if err := st.Move(ctx, "a", "a2"); err != nil {
		t.Fatalf("move whose answer was lost: %v", err)
	}
	if _, err := os.Stat(filepath.Join(drive, "a2")); err != nil {
		t.Fatal("moved file missing")
	}
	proxy.Add(testutil.Fault{Match: isMethod("DELETE"), Kind: testutil.DropAfter, Count: 1})
	m.Reset()
	if err := st.Remove(ctx, "b"); err != nil {
		t.Fatalf("remove whose answer was lost: %v", err)
	}
	if _, err := os.Stat(filepath.Join(drive, "b")); err == nil {
		t.Fatal("file still there")
	}
}

func TestRedactScrubsCredentials(t *testing.T) {
	for _, c := range []struct{ in, notWant string }{
		{"Get https://user:hunter2@host/x failed", "hunter2"},
		{"GET /d/a?sign=abcdef123456&x=1: 403", "abcdef123456"},
		{"request failed: access_token=ya29.SECRET.value more", "SECRET"},
		{"Authorization: Bearer eyJhbGciOi.payload.sig", "eyJhbGciOi"},
		{`{"password":"p4ss w0rd","user":"a"}`, "p4ss"},
		{"https://cdn.115.com/f?k=115SECRETKEY&t=1234", "115SECRETKEY"},
		{"https://oss.example.com/a?OSSAccessKeyId=LTAI5tSECRET&Expires=123", "LTAI5tSECRET"},
		{"https://s3.example.com/a?X-Amz-Credential=AKIASECRET%2F2026&X-Amz-Security-Token=FwoGSECRET", "FwoGSECRET"},
	} {
		got := aspect.Scrub(c.in)
		if strings.Contains(got, c.notWant) {
			t.Errorf("Scrub(%q) = %q still contains the secret", c.in, got)
		}
	}
	if got := aspect.Scrub("plain error: file not found"); got != "plain error: file not found" {
		t.Errorf("harmless text was changed: %q", got)
	}
}

type upperSHA1Store struct {
	store.Store
	puts int
}

func (u *upperSHA1Store) Put(ctx context.Context, p string, src store.Source, o store.PutOpts) error {
	u.puts++
	if err := u.Store.Put(ctx, p, src, o); err != nil {
		return err
	}
	return errors.New("connection reset after write")
}

func (u *upperSHA1Store) Stat(ctx context.Context, p string) (store.Entry, error) {
	e, err := u.Store.Stat(ctx, p)
	if err == nil {
		e.SHA1 = strings.ToUpper(e.SHA1)
	}
	return e, err
}

func (u *upperSHA1Store) Hash(ctx context.Context, p string) (string, error) {
	h, err := u.Store.Hash(ctx, p)
	return strings.ToUpper(h), err
}

func TestRetryPutMatchesUppercaseSHA1(t *testing.T) {
	ctx := context.Background()
	base := &upperSHA1Store{Store: testutil.LocalStore(t, t.TempDir())}
	r := aspect.Retry(base, aspect.RetryOpts{Attempts: 3, Base: time.Millisecond, Max: 5 * time.Millisecond})
	data := []byte("hello sha1 case")
	if err := base.Store.Put(ctx, "ref", store.Bytes(data), store.PutOpts{Size: int64(len(data))}); err != nil {
		t.Fatal(err)
	}
	h, err := base.Store.Hash(ctx, "ref")
	if err != nil || h == "" {
		t.Fatalf("Hash: %q %v", h, err)
	}
	if err := r.Put(ctx, "obj", store.Bytes(data), store.PutOpts{Size: int64(len(data)), SHA1: strings.ToLower(h)}); err != nil {
		t.Fatalf("Put failed despite matching uppercase SHA1 on drive: %v", err)
	}
	if base.puts != 1 {
		t.Fatalf("Put ran %d times, want 1 (should recognise landed upload by case-insensitive SHA1)", base.puts)
	}
}

type blockingListStore struct {
	store.Store
	mu      sync.Mutex
	order   []string
	blockOn string
	entered chan struct{}
	release chan struct{}
}

func (b *blockingListStore) List(ctx context.Context, dir string) ([]store.Entry, error) {
	if dir == b.blockOn {
		close(b.entered)
		<-b.release
	}
	b.mu.Lock()
	b.order = append(b.order, dir)
	b.mu.Unlock()
	return nil, nil
}

func TestGatePrioritizesForegroundOverBackground(t *testing.T) {
	bs := &blockingListStore{
		Store:   testutil.LocalStore(t, t.TempDir()),
		blockOn: "holder",
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	g := aspect.Gate(bs, aspect.GateOpts{MetaInflight: 1})

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = g.List(context.Background(), "holder")
	}()
	<-bs.entered

	// Enqueue 4 background calls behind the single MetaInflight slot.
	for i := 0; i < 4; i++ {
		name := fmt.Sprintf("bg-%d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = g.List(aspect.WithBackground(context.Background()), name)
		}()
	}
	time.Sleep(40 * time.Millisecond)

	// Enqueue a foreground call last — it must run before the queued background calls.
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = g.List(context.Background(), "fg-interactive")
	}()
	time.Sleep(40 * time.Millisecond)

	close(bs.release)
	wg.Wait()

	if len(bs.order) < 2 || bs.order[1] != "fg-interactive" {
		t.Fatalf("foreground call was not prioritized ahead of queued background calls: order=%v", bs.order)
	}
}

type absentRecordStore struct {
	store.Store
	mu       sync.Mutex
	seen     []bool
	failOnce bool
}

func (s *absentRecordStore) Put(ctx context.Context, p string, src store.Source, o store.PutOpts) error {
	s.mu.Lock()
	s.seen = append(s.seen, o.Absent)
	fail := s.failOnce
	s.failOnce = false
	s.mu.Unlock()
	if fail {
		return errors.New("transient upload drop")
	}
	return s.Store.Put(ctx, p, src, o)
}

func TestRetryClearsAbsentAfterFirstAttempt(t *testing.T) {
	rec := &absentRecordStore{
		Store:    testutil.LocalStore(t, t.TempDir()),
		failOnce: true,
	}
	st := aspect.Retry(rec, aspect.RetryOpts{Attempts: 3, Base: time.Millisecond, Max: 5 * time.Millisecond})
	if err := st.Put(context.Background(), "new.bin", store.Bytes([]byte("hello")), store.PutOpts{Size: 5, Absent: true}); err != nil {
		t.Fatalf("retry Put: %v", err)
	}
	if len(rec.seen) != 2 || !rec.seen[0] || rec.seen[1] {
		t.Fatalf("Absent flags across retry attempts = %v, want [true false]", rec.seen)
	}
}
