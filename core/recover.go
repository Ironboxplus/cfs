package core

import (
	"archive/zip"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Ironboxplus/cfs/metalog"
	"github.com/Ironboxplus/cfs/store"
)

// ErrEpochConflict is returned when the drive holds two different segments
// with the same sequence number: two writers wrote at once. cfs reports it
// and never merges silently.
var ErrEpochConflict = errors.New("cfs: two segments with the same sequence number (writer conflict)")

var packRE = regexp.MustCompile(`^p-(\d+)-(\d+)\.zip$`)

func (v *Volume) segRefs(ctx context.Context) ([]metalog.Ref, error) {
	refs, err := v.log.ListSegments(ctx)
	if err != nil {
		return nil, err
	}
	for i := 1; i < len(refs); i++ {
		if refs[i].Seq == refs[i-1].Seq {
			return nil, fmt.Errorf("%w: seq %d in epochs %d and %d", ErrEpochConflict, refs[i].Seq, refs[i-1].Epoch, refs[i].Epoch)
		}
	}
	return refs, nil
}

// fetchBaseCheckpoint puts the newest readable checkpoint of the drive in
// place of a missing local index. With no usable checkpoint the index starts
// empty and catchUp replays every segment.
func (v *Volume) fetchBaseCheckpoint(ctx context.Context, dbPath string) error {
	cks, err := v.log.ListCheckpoints(ctx)
	if err != nil {
		return err
	}
	for i := len(cks) - 1; i >= 0; i-- {
		tmp := dbPath + ".fetch"
		os.Remove(tmp)
		if err := v.log.FetchCheckpoint(ctx, cks[i], tmp); err != nil {
			v.logf("cfs: checkpoint %s unusable, trying an older one: %v", cks[i].Name, err)
			continue
		}
		ix, err := openIndexFile(tmp)
		if err == nil {
			var n int
			err = ix.db.QueryRow("SELECT count(*) FROM files").Scan(&n)
			if err == nil {
				err = ix.tx(func(tx *sql.Tx) error {
					for _, q := range []string{
						"DELETE FROM kv WHERE k IN ('writer_id','epoch','inited','dmv_intent','ddirs_complete')",
						"DELETE FROM pending", "DELETE FROM inflight", "DELETE FROM staged", "DELETE FROM ddirs", "DELETE FROM deferred",
					} {
						if _, err := tx.Exec(q); err != nil {
							return err
						}
					}
					return kvSet(tx, "base_seq", strconv.FormatUint(cks[i].Seq, 10))
				})
			}
			ix.close()
		}
		if err != nil {
			v.logf("cfs: checkpoint %s unusable, trying an older one: %v", cks[i].Name, err)
			os.Remove(tmp)
			continue
		}
		for _, ext := range []string{"", "-wal", "-shm"} {
			os.Remove(dbPath + ext)
		}
		return os.Rename(tmp, dbPath)
	}
	return nil
}

// applySegment applies a segment to the local index and records its name.
func (v *Volume) applySegment(seg metalog.Segment) error {
	key := segKeyOf(seg.Epoch, seg.Seq)
	base := v.ix.kvUint("base_seq")
	return v.ix.tx(func(tx *sql.Tx) error {
		// A segment of several commits (batched logging) applies each of them
		// in turn; one the index already has through a checkpoint is skipped.
		recs := seg.Records
		for _, x := range seg.Extra {
			part := recs[:min(x.R, len(recs))]
			recs = recs[len(part):]
			if _, err := tx.Exec("INSERT OR IGNORE INTO segs(name) VALUES(?)", segKeyOf(x.Epoch, x.Seq)); err != nil {
				return err
			}
			if x.Seq <= base {
				continue
			}
			for _, r := range part {
				if err := applyRecord(tx, r, x.Seq); err != nil {
					return fmt.Errorf("segment %s: %w", key, err)
				}
			}
			if _, err := tx.Exec("INSERT OR REPLACE INTO packs(name,epoch,seq,bytes,sha1,members,dead_at) VALUES(?,?,?,?,?,?,0)",
				x.Name, x.Epoch, x.Seq, x.Bytes, x.SHA1, x.N); err != nil {
				return err
			}
		}
		for _, r := range recs {
			if err := applyRecord(tx, r, seg.Seq); err != nil {
				return fmt.Errorf("segment %s: %w", key, err)
			}
		}
		if seg.Pack != "" {
			if _, err := tx.Exec("INSERT OR REPLACE INTO packs(name,epoch,seq,bytes,sha1,members,dead_at) VALUES(?,?,?,?,?,?,0)",
				seg.Pack, seg.Epoch, seg.Seq, seg.PackBytes, seg.PackSHA1, seg.PackN); err != nil {
				return err
			}
		}
		_, err := tx.Exec("INSERT OR IGNORE INTO segs(name) VALUES(?)", key)
		return err
	})
}

// errSegmentGone: a segment that was listed is gone when it is read (the writer
// cleaned the log up in the meantime).
var errSegmentGone = errors.New("cfs: a log segment was deleted while it was being read")

// catchUp applies the drive's segments this index hasn't seen, in sequence
// order, and raises the sequence counter above everything on the drive. An
// index that is behind the newest checkpoint is reloaded from it (the segments
// before it may have been cleaned up), and so is one whose segment disappears
// while it reads.
//
// listed, if not nil, is a listing of the log made just before, which the first
// attempt uses instead of listing again.
func (v *Volume) catchUp(ctx context.Context, listed *[]metalog.Ref) error {
	for attempt := 0; ; attempt++ {
		err := v.catchUpOnce(ctx, listed)
		if errors.Is(err, errSegmentGone) && attempt < 3 {
			listed = nil // the log has changed since it was listed
			continue
		}
		return err
	}
}

// segRefsOr is listed when there is one, and the log's listing otherwise.
func (v *Volume) segRefsOr(ctx context.Context, listed *[]metalog.Ref) ([]metalog.Ref, error) {
	if listed != nil {
		return *listed, nil
	}
	return v.segRefs(ctx)
}

func (v *Volume) catchUpOnce(ctx context.Context, listed *[]metalog.Ref) error {
	refs, err := v.segRefsOr(ctx, listed)
	if err != nil {
		return err
	}
	cks, err := v.log.ListCheckpoints(ctx)
	if err != nil {
		return err
	}
	base := v.ix.kvUint("base_seq")
	known := map[string]bool{}
	rows, err := v.ix.db.Query("SELECT name FROM segs")
	if err != nil {
		return err
	}
	applied := base
	for rows.Next() {
		var n string
		rows.Scan(&n)
		known[n] = true
		if _, s, ok := parseSegKey(n); ok {
			applied = max(applied, s)
		}
	}
	rows.Close()
	if n := len(cks); n > 0 && cks[n-1].Seq > applied {
		// Behind the newest checkpoint: start from it instead of the segments,
		// some of which may be gone. (An index with nothing yet takes the
		// segments, or its first checkpoint, as before.)
		if !v.hasLocalWork() {
			if err := v.reloadFromCheckpoint(ctx, cks); err != nil {
				v.logf("cfs: not reloading from the newest checkpoint: %v", err)
			} else {
				base = v.ix.kvUint("base_seq")
				known = map[string]bool{}
			}
		}
	}
	if len(refs) == 0 && base == 0 {
		var n int
		v.ix.db.QueryRow("SELECT count(*) FROM packs").Scan(&n)
		if n == 0 && len(cks) == 0 {
			if err := v.recoverFromPacks(ctx); err != nil {
				return err
			}
		}
	}
	var top uint64
	for i, ref := range refs {
		top = max(top, ref.Seq)
		if ref.Seq <= base || known[segKeyOf(ref.Epoch, ref.Seq)] {
			continue
		}
		seg, err := v.log.ReadSegment(ctx, ref)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return errSegmentGone
			}
			// The newest segment can be the leftover of an upload that was cut
			// short: it was never verified, so nothing was acknowledged for it.
			// Only a genuinely corrupt segment (metalog.ErrCorrupt) is discarded;
			// a transient network/rate-limit error fails replay so the segment stays intact.
			if i == len(refs)-1 && errors.Is(err, metalog.ErrCorrupt) {
				v.logf("cfs: ignoring unreadable newest log segment %s (an interrupted upload): %v", ref.Name, err)
				if !v.ReadOnly() && !v.fenced.Load() {
					if derr := v.log.DeleteSegment(ctx, ref); derr != nil {
						v.logf("cfs: could not remove unreadable log segment %s: %v", ref.Name, derr)
					}
				}
				continue
			}
			return fmt.Errorf("cfs: replay %s: %w", ref.Name, err)
		}
		if err := v.applySegment(seg); err != nil {
			return err
		}
	}
	var ckSeq uint64
	for _, c := range cks {
		top = max(top, c.Seq)
		ckSeq = max(ckSeq, c.Seq)
	}
	var since, bytes int64
	for _, r := range refs {
		if r.Seq > ckSeq {
			since++
			bytes += r.Size
		}
	}
	v.segsNew.Store(since)
	v.segBytes.Store(bytes)
	if !v.ReadOnly() { // a reader never allocates a number
		if ents, err := v.st.List(ctx, CtlDir+"/packs"); err == nil {
			for _, e := range ents {
				if m := packRE.FindStringSubmatch(e.Name()); m != nil {
					s, _ := strconv.ParseUint(m[2], 10, 64)
					top = max(top, s)
				}
			}
		}
	}
	return v.ix.raiseSeq(top)
}

// reloadFromCheckpoint replaces the index with the newest usable checkpoint.
func (v *Volume) reloadFromCheckpoint(ctx context.Context, cks []metalog.Ref) error {
	for i := len(cks) - 1; i >= 0; i-- {
		tmp := filepath.Join(v.cfg.StateDir, "spool", fmt.Sprintf("reload-%d.db", time.Now().UnixNano()))
		if err := os.MkdirAll(filepath.Dir(tmp), 0o755); err != nil {
			return err
		}
		err := v.log.FetchCheckpoint(ctx, cks[i], tmp)
		if err == nil {
			err = v.ix.loadCheckpointFile(ctx, tmp, cks[i].Seq)
		}
		for _, ext := range []string{"", "-wal", "-shm"} {
			os.Remove(tmp + ext)
		}
		if err == nil {
			if v.dc != nil {
				v.dc.reset()
			}
			v.logf("cfs: reloaded the index from checkpoint %s", cks[i].Name)
			return nil
		}
		v.logf("cfs: checkpoint %s unusable, trying an older one: %v", cks[i].Name, err)
	}
	return errors.New("no usable checkpoint")
}

// recoverLocal finishes what a crash of this process interrupted: a directory
// move that was only half done, and log segments that were sealed locally.
// listed is as for catchUp.
func (v *Volume) recoverLocal(ctx context.Context, listed *[]metalog.Ref) error {
	if s, ok := v.ix.kvGet("dmv_intent"); ok {
		var rec metalog.Record
		if err := json.Unmarshal([]byte(s), &rec); err != nil {
			return err
		}
		_, dstErr := v.st.Stat(ctx, rec.To)
		_, srcErr := v.st.Stat(ctx, rec.Path)
		switch {
		case dstErr == nil && errors.Is(srcErr, store.ErrNotFound): // the drive did move it
			// The folder record follows, unless this start's walk already saw the result.
			stale, err := v.ix.anyDDirUnder(rec.Path)
			if err != nil {
				return err
			}
			err = v.ix.tx(func(tx *sql.Tx) error {
				if err := applyRecord(tx, rec, 0); err != nil {
					return err
				}
				if stale {
					if err := moveDDirs(tx, rec.Path, rec.To); err != nil {
						return err
					}
				}
				if err := addPending(tx, rec); err != nil {
					return err
				}
				_, err := tx.Exec("DELETE FROM kv WHERE k='dmv_intent'")
				return err
			})
			if err != nil {
				return err
			}
			v.logf("cfs: completed interrupted directory move %s -> %s", rec.Path, rec.To)
		case srcErr == nil && errors.Is(dstErr, store.ErrNotFound): // it never happened
			if err := v.ix.tx(func(tx *sql.Tx) error { _, e := tx.Exec("DELETE FROM kv WHERE k='dmv_intent'"); return e }); err != nil {
				return err
			}
		default:
			return fmt.Errorf("cfs: interrupted directory move %s -> %s found in an unclear state (src: %v, dst: %v); run fsck",
				rec.Path, rec.To, srcErr, dstErr)
		}
	}
	refs, err := v.segRefsOr(ctx, listed)
	if err != nil {
		return err
	}
	onDrive := map[string]metalog.Ref{}
	for _, r := range refs {
		onDrive[segKeyOf(r.Epoch, r.Seq)] = r
	}
	// Packs whose commit was interrupted after the segment reached the drive:
	// the puts are applied now. Their pending rows ride in the same segment.
	rows, err := v.ix.db.Query("SELECT name FROM inflight")
	if err != nil {
		return err
	}
	var names []string
	for rows.Next() {
		var n string
		rows.Scan(&n)
		names = append(names, n)
	}
	rows.Close()
	sort.Strings(names)
	for _, key := range names {
		if ref, ok := onDrive[key]; ok {
			seg, err := v.log.ReadSegment(ctx, ref)
			if err != nil {
				// Only a segment whose bytes were read and cannot be decoded is
				// debris. Any other failure (the drive, the network, a cancelled
				// context) says nothing about the segment: stop here, keep it and
				// its rows, and the next Open looks again.
				if !errors.Is(err, metalog.ErrCorrupt) && !isNotFound(err) {
					return fmt.Errorf("cfs: read log segment %s of an interrupted commit: %w", ref.Name, err)
				}
				// Cut short by the crash: it was never complete, so the batch was
				// never acknowledged. Remove the debris and give the rows back.
				v.logf("cfs: log segment %s of an interrupted commit is unreadable, discarding it: %v", ref.Name, err)
				if !v.ReadOnly() && !isNotFound(err) {
					if derr := v.log.DeleteSegment(ctx, ref); derr != nil {
						v.logf("cfs: could not remove unreadable log segment %s: %v", ref.Name, derr)
					}
				}
				v.releaseInflight(key)
				// It is not a segment on the drive any more (or not a whole one):
				// the rows sealed under it must be uploaded again, not dropped as
				// "already there" by the loop below.
				delete(onDrive, key)
				continue
			}
			err = v.ix.tx(func(tx *sql.Tx) error {
				for _, r := range seg.Records {
					if r.Op == metalog.OpPut {
						if err := applyRecord(tx, r, seg.Seq); err != nil {
							return err
						}
						// The staged copy is on the drive now: nothing to replay.
						if _, err := tx.Exec("DELETE FROM staged WHERE path=? AND sha1=? AND size=? AND mtime=?",
							r.Path, r.SHA1, r.Size, r.MTime); err != nil {
							return err
						}
					}
				}
				if _, err := tx.Exec("INSERT OR REPLACE INTO packs(name,epoch,seq,bytes,sha1,members,dead_at) VALUES(?,?,?,?,?,?,0)",
					seg.Pack, seg.Epoch, seg.Seq, seg.PackBytes, seg.PackSHA1, seg.PackN); err != nil {
					return err
				}
				if _, err := tx.Exec("DELETE FROM pending WHERE seg=?", key); err != nil {
					return err
				}
				_, err := tx.Exec("DELETE FROM inflight WHERE name=?", key)
				return err
			})
			if err != nil {
				return err
			}
			v.logf("cfs: recovered pack %s committed before the crash", seg.Pack)
		} else {
			v.releaseInflight(key)
		}
	}
	// Sealed metadata segments that did reach the drive need no more upload.
	sealed, err := readPending(v.ix.db, "WHERE seg IS NOT NULL")
	if err != nil {
		return err
	}
	checked := map[string]bool{}
	for _, p := range sealed {
		ref, ok := onDrive[p.Seg]
		if !ok || checked[p.Seg] {
			continue
		}
		checked[p.Seg] = true
		// A file of that name is not yet a segment that reached the drive: the
		// process may have died while it was being written. Only a segment that
		// reads back whole means its rows are logged.
		if _, err := v.log.ReadSegment(ctx, ref); err != nil {
			if !errors.Is(err, metalog.ErrCorrupt) && !isNotFound(err) {
				// not the segment's fault: keep it and its rows, the next Open retries
				return fmt.Errorf("cfs: read log segment %s: %w", ref.Name, err)
			}
			v.logf("cfs: log segment %s is unreadable, uploading its rows again: %v", ref.Name, err)
			if !v.ReadOnly() && !isNotFound(err) {
				if derr := v.log.DeleteSegment(ctx, ref); derr != nil {
					v.logf("cfs: could not remove unreadable log segment %s: %v", ref.Name, derr)
				}
			}
			continue
		}
		if _, err := v.ix.db.Exec("DELETE FROM pending WHERE seg=?", p.Seg); err != nil {
			return err
		}
	}
	// Packs that were uploaded and not logged: once the commits above are
	// settled, so that their segment does not reach over one of them.
	if err := v.recoverDeferred(ctx); err != nil {
		return err
	}
	// With the index complete: what was half done on the drive.
	return v.finishInterrupted(ctx)
}

// Refresh applies segments written to the drive by the writer since this
// volume last looked. A read-only volume calls it to follow the writer.
func (v *Volume) Refresh(ctx context.Context) error {
	v.catchMu.Lock()
	defer v.catchMu.Unlock()
	if !v.ReadOnly() {
		return nil
	}
	v.dc.reset()
	return v.catchUp(ctx, nil)
}

// Checkpoint uploads a snapshot of the index. Rebuilding then needs only that
// snapshot and the segments after it. It waits for packs in commit, so the
// snapshot is a consistent cut of the log.
func (v *Volume) Checkpoint(ctx context.Context) error {
	if _, _, err := v.writeCheckpoint(ctx, false); err != nil {
		return err
	}
	// What an older checkpoint has made garbage goes now, if it has been on
	// the drive long enough.
	if rep, err := v.cleanLog(ctx); err != nil {
		v.logf("cfs: cleaning the log: %v", err)
	} else if rep.Segments+rep.Checkpoints+rep.Failed > 0 {
		v.logf("cfs: cleaned the log: %d segments and %d checkpoints deleted, %d deletes failed", rep.Segments, rep.Checkpoints, rep.Failed)
	}
	return nil
}

// writeCheckpoint uploads the snapshot. With onlyIfNew it first lists the
// drive's checkpoints and does nothing when the newest one already covers every
// segment there is; seq is then that newest checkpoint's. It does not clean up.
func (v *Volume) writeCheckpoint(ctx context.Context, onlyIfNew bool) (seq uint64, written bool, err error) {
	if err := v.writable(); err != nil {
		return 0, false, err
	}
	if err := v.flushMeta(ctx); err != nil {
		return 0, false, err
	}
	v.ckptOne.Lock()
	defer v.ckptOne.Unlock()
	if onlyIfNew {
		cks, err := v.log.ListCheckpoints(ctx)
		if err != nil {
			return 0, false, err
		}
		if len(cks) > 0 {
			newest := cks[len(cks)-1].Seq
			if v.ix.kvUint("next_seq") <= newest+1 {
				return newest, false, nil
			}
		}
	}
	tf, err := os.CreateTemp(filepath.Join(v.cfg.StateDir, "spool"), "ckpt-*.db")
	if err != nil {
		return 0, false, err
	}
	tmp := tf.Name()
	tf.Close()
	os.Remove(tmp) // VACUUM INTO wants to create the file itself
	defer os.Remove(tmp)
	v.structMu.Lock()
	v.ckptMu.Lock()
	next := v.ix.kvUint("next_seq")
	if next <= 1 {
		v.ckptMu.Unlock()
		v.structMu.Unlock()
		return 0, false, nil
	}
	seq = next - 1
	_, err = v.ix.db.Exec("VACUUM INTO ?", tmp)
	v.ckptMu.Unlock()
	v.structMu.Unlock()
	if err != nil {
		return 0, false, fmt.Errorf("cfs: snapshot index: %w", err)
	}
	if err := v.checkLease(ctx); err != nil {
		return 0, false, err
	}
	if err := v.log.PutCheckpoint(ctx, v.epoch, seq, tmp); err != nil {
		return 0, false, err
	}
	v.segsNew.Store(0)
	v.segBytes.Store(0)
	_ = v.ix.kvSet("last_ckpt_seq", strconv.FormatUint(seq, 10))
	_ = v.ix.kvSet("last_ckpt_at", strconv.FormatInt(nowUnix(), 10))
	return seq, true, nil
}

func (v *Volume) maybeCheckpoint() {
	if v.closed.Load() || v.closing.Load() {
		return
	}
	if !v.ckptRun.CompareAndSwap(false, true) {
		return
	}
	if !v.goBG(func() {
		defer v.ckptRun.Store(false)
		if err := v.Checkpoint(v.ctx); err != nil && v.ctx.Err() == nil {
			v.logf("cfs: checkpoint: %v", err)
		}
	}) {
		v.ckptRun.Store(false)
	}
}

// packReaderAt reads a pack on the drive through ranged requests, so that
// archive/zip can find the central directory at the end without downloading it.
type packReaderAt struct {
	ctx  context.Context
	st   store.Store
	path string
}

func (r *packReaderAt) ReadAt(p []byte, off int64) (int, error) {
	rc, err := r.st.Open(r.ctx, r.path, off, int64(len(p)))
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	return io.ReadFull(rc, p)
}

// recoverFromPacks rebuilds the index from the manifests the packs carry
// themselves. It is the last resort when the drive has packs but no usable log
// or checkpoint. Packs are applied in sequence order, so the newest version of
// each path wins; what the log would have said about deletions and renames made
// after a pack was written is gone, so such files come back under the name they
// had when they were packed.
func (v *Volume) recoverFromPacks(ctx context.Context) error {
	ents, err := v.st.List(ctx, CtlDir+"/packs")
	if err != nil {
		if isNotFound(err) {
			return nil
		}
		return err
	}
	type pk struct {
		name       string
		epoch, seq uint64
		size       int64
	}
	var packs []pk
	for _, e := range ents {
		if m := packRE.FindStringSubmatch(e.Name()); m != nil && !e.IsDir {
			ep, _ := strconv.ParseUint(m[1], 10, 64)
			sq, _ := strconv.ParseUint(m[2], 10, 64)
			packs = append(packs, pk{e.Name(), ep, sq, e.Size})
		}
	}
	sort.Slice(packs, func(i, j int) bool { return packs[i].seq < packs[j].seq })
	if len(packs) == 0 {
		return nil
	}
	v.logf("cfs: no log or checkpoint on the drive: rebuilding the index from the manifests of %d packs", len(packs))
	for _, p := range packs {
		ra := &packReaderAt{ctx: ctx, st: v.st, path: CtlDir + "/packs/" + p.name}
		zr, err := zip.NewReader(ra, p.size)
		if err != nil {
			v.logf("cfs: pack %s unreadable, skipped: %v", p.name, err)
			continue
		}
		var man *zip.File
		for _, f := range zr.File {
			if f.Name == manifestName {
				man = f
			}
		}
		if man == nil {
			v.logf("cfs: pack %s has no manifest, skipped", p.name)
			continue
		}
		rc, err := man.Open()
		if err != nil {
			continue
		}
		var pm packManifest
		err = json.NewDecoder(rc).Decode(&pm)
		rc.Close()
		if err != nil {
			v.logf("cfs: pack %s manifest unreadable, skipped: %v", p.name, err)
			continue
		}
		seg := metalog.Segment{Epoch: p.epoch, Seq: p.seq, Pack: p.name, PackBytes: p.size, PackN: len(pm.Members), Records: pm.Members}
		if err := v.applySegment(seg); err != nil {
			return err
		}
	}
	return nil
}

// finishInterrupted completes what a crash left half done on the drive and in
// the index: removals of large files shadowed by a packed file, and moves.
func (v *Volume) finishInterrupted(ctx context.Context) error {
	if v.ReadOnly() {
		return nil
	}
	rows, err := v.ix.db.Query("SELECT k, v FROM kv WHERE k LIKE 'stray:%' OR k LIKE 'mv:%' OR k LIKE 'putbig:%'")
	if err != nil {
		return err
	}
	type kvp struct{ k, v string }
	var todo []kvp
	for rows.Next() {
		var x kvp
		if err := rows.Scan(&x.k, &x.v); err != nil {
			rows.Close()
			return err
		}
		todo = append(todo, x)
	}
	rows.Close()
	for _, x := range todo {
		switch {
		case strings.HasPrefix(x.k, strayKey):
			p := strings.TrimPrefix(x.k, strayKey)
			// Only while the packed file is still the one the name stands for:
			// a large file written since is the new version.
			if _, ok, err := v.ix.getCommitted(p); err != nil {
				return err
			} else if ok {
				if err := v.st.Remove(ctx, p); err != nil && !isNotFound(err) {
					return fmt.Errorf("cfs: remove shadowed large file %s: %w", p, err)
				}
				v.dc.cacheDel(p) // an earlier step of this loop may have cached the folder
			}
		case strings.HasPrefix(x.k, putBigKey):
			// The large upload was never acknowledged (the key goes before the
			// acknowledgement), and it may be whole, partial or absent: take it
			// back, the small version stays what the name stands for.
			p := strings.TrimPrefix(x.k, putBigKey)
			if _, ok, err := v.ix.getCommitted(p); err != nil {
				return err
			} else if ok {
				if err := v.st.Remove(ctx, p); err != nil && !isNotFound(err) {
					return fmt.Errorf("cfs: remove unacknowledged large file %s: %w", p, err)
				}
				v.dc.cacheDel(p)
			}
		case strings.HasPrefix(x.k, mvKey):
			var in mvIntent
			if err := json.Unmarshal([]byte(x.v), &in); err != nil {
				return err
			}
			if err := v.finishMove(ctx, in); err != nil {
				return fmt.Errorf("cfs: finish interrupted move %s -> %s: %w", in.Src, in.Dst, err)
			}
			v.logf("cfs: completed interrupted move %s -> %s", in.Src, in.Dst)
		}
		if _, err := v.ix.db.Exec("DELETE FROM kv WHERE k=?", x.k); err != nil {
			return err
		}
	}
	return nil
}

// loadDirs brings the directory records up to date after opening: directories
// of the namespace for the files of an index made before they were recorded.
// The folders of the drive (ddirs) are not walked: a writer learns them when a
// change needs them (ddirs.go), and what an earlier tenure of the lease
// recorded may be out of date, so a writer starts without it. A read-only
// volume asks the drive instead.
func (v *Volume) loadDirs(ctx context.Context) error {
	if err := v.ix.backfillDirs(); err != nil {
		return err
	}
	if v.ReadOnly() {
		return nil
	}
	v.dk.reset()
	if err := v.ix.tx(func(tx *sql.Tx) error { _, err := tx.Exec("DELETE FROM ddirs"); return err }); err != nil {
		return err
	}
	v.dc.reset()
	return nil
}

// backfillDirs records the directories of the files of an index made before
// directories were recorded.
func (ix *index) backfillDirs() error {
	if _, ok := ix.kvGet("dirs_backfilled"); ok {
		return nil
	}
	return ix.tx(func(tx *sql.Tx) error {
		rows, err := tx.Query("SELECT DISTINCT dir FROM files")
		if err != nil {
			return err
		}
		var ds []string
		for rows.Next() {
			var d string
			if err := rows.Scan(&d); err != nil {
				rows.Close()
				return err
			}
			ds = append(ds, d)
		}
		rows.Close()
		for _, d := range ds {
			if err := ensureDirs(tx, d, 0); err != nil {
				return err
			}
		}
		return kvSet(tx, "dirs_backfilled", "1")
	})
}
