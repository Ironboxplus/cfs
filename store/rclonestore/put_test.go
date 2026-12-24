package rclonestore_test

import (
	"context"
	"io"
	"sync/atomic"
	"testing"

	"github.com/Ironboxplus/cfs/store"
	"github.com/Ironboxplus/cfs/store/rclonestore"
	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/fs"
)

// lookupFs is rclone's local backend that counts the lookups of an object by
// name. Nothing else is changed.
type lookupFs struct {
	fs.Fs
	lookups atomic.Int64
}

func (f *lookupFs) NewObject(ctx context.Context, remote string) (fs.Object, error) {
	f.lookups.Add(1)
	return f.Fs.NewObject(ctx, remote)
}

func newLookupStore(t *testing.T) (*rclonestore.Store, *lookupFs) {
	t.Helper()
	local, err := fs.NewFs(context.Background(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	f := &lookupFs{Fs: local}
	return rclonestore.New(f), f
}

func content(t *testing.T, st store.Store, p string) string {
	t.Helper()
	rc, err := st.Open(context.Background(), p, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A name that is never reused (a lease file, a log segment, a pack) is put
// without asking the drive whether it exists: on a drive that answers one call
// a second, and finds a missing file by listing its folder, that question was a
// listing of its own.
func TestRclonestorePutOfAUniqueNameDoesNotLookItUp(t *testing.T) {
	ctx := context.Background()
	st, f := newLookupStore(t)
	if err := st.Put(ctx, "dir/one.json", store.Bytes([]byte("abc")), store.PutOpts{Size: 3, Unique: true}); err != nil {
		t.Fatal(err)
	}
	if n := f.lookups.Load(); n != 0 {
		t.Fatalf("a put of a unique name looked the name up %d times", n)
	}
	if got := content(t, st, "dir/one.json"); got != "abc" {
		t.Fatalf("content %q", got)
	}
}

func TestRclonestorePutOfAnAbsentNameDoesNotLookItUp(t *testing.T) {
	ctx := context.Background()
	st, f := newLookupStore(t)
	if err := st.Put(ctx, "dir/new.bin", store.Bytes([]byte("xyz")), store.PutOpts{Size: 3, Absent: true}); err != nil {
		t.Fatal(err)
	}
	if n := f.lookups.Load(); n != 0 {
		t.Fatalf("a put of an absent name looked the name up %d times", n)
	}
	if got := content(t, st, "dir/new.bin"); got != "xyz" {
		t.Fatalf("content %q", got)
	}
}

// A name that may already hold other content is still replaced in place.
func TestRclonestorePutOverwritesAnExistingName(t *testing.T) {
	ctx := context.Background()
	st, f := newLookupStore(t)
	for _, c := range []string{"first", "second one"} {
		if err := st.Put(ctx, "x.txt", store.Bytes([]byte(c)), store.PutOpts{Size: int64(len(c))}); err != nil {
			t.Fatal(err)
		}
	}
	if got := content(t, st, "x.txt"); got != "second one" {
		t.Fatalf("content after the overwrite: %q", got)
	}
	if n := f.lookups.Load(); n < 2 {
		t.Fatalf("puts without Unique looked the name up %d times, want one each", n)
	}
}
