//  Copyright 2026-Present Couchbase, Inc.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	forestdb "github.com/couchbase/forestdb/tests/indexer_workload/fdb"
)

// The key in the "default" KV store holding the list of persisted
// snapshots (as the indexer does).
var snapshotListKey = []byte("snapshots-list")

// inMemorySeq is the seqnum used to open an in-memory snapshot
// (FDB_SNAPSHOT_INMEM).
const inMemorySeq = forestdb.SeqNum(math.MaxUint64)

type opKind int

const (
	opUpsert    opKind = iota // set a new secondary key for the document
	opUnchanged               // upsert with the current key (skipped)
	opMissing                 // upsert with a nil key ("missing" field)
	opDelete                  // delete the document
)

// mutation is a document mutation sent to the writer (as the indexer's
// mutation queue does).
type mutation struct {
	op    opKind
	doc   int
	value int
	pad   int
}

// Commands sent to the writer through the same channel as the
// mutations, so they are executed between two mutations (the indexer
// stops the flush while it creates a snapshot).
type snapshotRequest struct {
	commit bool
	done   chan struct{}
}

type rollbackRequest struct{ done chan struct{} }

type restartRequest struct{ done chan struct{} }

// slice mimics the indexer's fdbSlice: one ForestDB file per index
// partition, with a main index, a back index (docid -> key, for
// secondary indexes) and the snapshot list in the default KV store.
type slice struct {
	id      int
	primary bool
	opts    *options
	stats   *stats
	dir     string
	rnd     *rand.Rand // only used by the writer goroutine

	fileNo   int    // protected by compactLock
	currfile string // protected by compactLock

	// dbfile is used for the writes and commits, compactFd for the
	// compaction (so writes can continue concurrently) and statFd (read
	// only) for the space used.
	dbfile, compactFd, statFd *forestdb.File
	statLock                  sync.Mutex

	main, back, meta *forestdb.KVStore
	metaLock         sync.Mutex

	cmdCh chan any

	// Owned by the writer goroutine
	model     model
	infos     []snapshotInfo   // persisted snapshots, oldest first
	persisted map[uint64]model // expected content of the persisted snapshots
	nextSnap  uint64

	snapLock sync.Mutex
	latest   *snapshot

	// Readers hold lifecycle for reading while scanning a snapshot, and
	// a restart (which closes and reopens all handles) holds it for
	// writing.
	lifecycle     sync.RWMutex
	openSnapshots sync.WaitGroup
	// Serializes compaction and restart
	compactLock sync.Mutex
}

func (s *slice) fail(format string, args ...any) {
	s.stats.fail(fmt.Sprintf("partition %d: ", s.id)+format, args...)
}

func newSlice(id int, primary bool, opts *options, st *stats) (*slice, error) {
	s := &slice{
		id:        id,
		primary:   primary,
		opts:      opts,
		stats:     st,
		dir:       filepath.Join(opts.dir, fmt.Sprintf("partition-%d", id)),
		rnd:       rand.New(rand.NewPCG(opts.seed, uint64(id))),
		cmdCh:     make(chan any, opts.queueSize),
		model:     make(model),
		persisted: make(map[uint64]model),
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return nil, err
	}
	s.currfile = s.filename(0)
	if err := s.open(); err != nil {
		return nil, err
	}
	s.createSnapshot(false)
	return s, nil
}

func (s *slice) filename(n int) string {
	return filepath.Join(s.dir, fmt.Sprintf("data.fdb.%d", n))
}

// config returns the configuration the indexer opens its files with.
func (s *slice) config() *forestdb.Config {
	config := forestdb.DefaultConfig()
	config.SetDurabilityOpt(forestdb.DRB_ASYNC)
	config.SetBufferCacheSize(s.opts.bufferCache)
	config.SetMaxWriterLockProb(20)
	config.SetWalThreshold(s.opts.walSize)
	config.SetNumKeepingHeaders(uint8(s.opts.keepHeaders))
	if s.opts.fullCompaction {
		config.SetBlockReuseThreshold(0)
	}
	return config
}

// open opens the file handles and KV stores (as NewForestDBSlice does).
func (s *slice) open() error {
	var err error
	config := s.config()
	s.dbfile, err = forestdb.Open(s.currfile, config)
	if errors.Is(err, forestdb.FDB_RESULT_NO_DB_HEADERS) {
		// Nothing was ever committed to the file: the indexer removes
		// it and starts over.
		_ = os.Remove(s.currfile)
		s.dbfile, err = forestdb.Open(s.currfile, config)
	}
	if err != nil {
		return fmt.Errorf("open %s: %w", s.currfile, err)
	}
	if s.compactFd, err = forestdb.Open(s.currfile, config); err != nil {
		return fmt.Errorf("open %s for compaction: %w", s.currfile, err)
	}
	statConfig := s.config()
	statConfig.SetOpenFlags(forestdb.OPEN_FLAG_RDONLY)
	if s.statFd, err = forestdb.Open(s.currfile, statConfig); err != nil {
		return fmt.Errorf("open %s read only: %w", s.currfile, err)
	}
	kvconfig := forestdb.DefaultKVStoreConfig()
	if s.main, err = s.dbfile.OpenKVStore("main", kvconfig); err != nil {
		return fmt.Errorf("open main: %w", err)
	}
	if !s.primary {
		if s.back, err = s.dbfile.OpenKVStore("back", kvconfig); err != nil {
			return fmt.Errorf("open back: %w", err)
		}
	}
	if s.meta, err = s.dbfile.OpenKVStore("default", kvconfig); err != nil {
		return fmt.Errorf("open default: %w", err)
	}
	return nil
}

// closeHandles closes all KV stores and files (as tryCloseFdbSlice does).
func (s *slice) closeHandles() {
	check := func(what string, err error) {
		if err != nil {
			s.fail("closing %s: %v", what, err)
		}
	}
	check("main", s.main.Close())
	if s.back != nil {
		check("back", s.back.Close())
	}
	check("default", s.meta.Close())
	check("stat file", s.statFd.Close())
	check("compaction file", s.compactFd.Close())
	check("file", s.dbfile.Close())
}

// run is the writer goroutine (the indexer's handleCommandsWorker):
// ForestDB has a single writer, so all writes and commits happen here.
func (s *slice) run(wg *sync.WaitGroup) {
	defer wg.Done()
	for cmd := range s.cmdCh {
		switch c := cmd.(type) {
		case mutation:
			if s.primary {
				s.applyPrimary(c)
			} else {
				s.applySecondary(c)
			}
			s.stats.mutations.Add(1)
		case snapshotRequest:
			s.createSnapshot(c.commit)
			close(c.done)
		case rollbackRequest:
			s.rollbackToRandomSnapshot()
			close(c.done)
		case restartRequest:
			s.restart()
			close(c.done)
		}
	}
}

// getKV returns the value of key, or nil if it doesn't exist.
func (s *slice) getKV(kvs *forestdb.KVStore, what string, key []byte) []byte {
	value, err := kvs.GetKV(key)
	if errors.Is(err, forestdb.FDB_RESULT_KEY_NOT_FOUND) {
		return nil
	}
	if err != nil {
		s.fail("get %q from %s: %v", key, what, err)
		return nil
	}
	if value == nil {
		value = []byte{}
	}
	return value
}

// applySecondary applies a mutation to a secondary index the way the
// indexer's insertSecIndex() and delete() do, verifying the back index
// against the model on the way.
func (s *slice) applySecondary(m mutation) {
	docid := docID(m.doc)
	oldkey := s.getKV(s.back, "back index", []byte(docid))
	if expected, ok := s.model[docid]; ok != (oldkey != nil) ||
		!bytes.Equal(oldkey, expected) {
		s.fail("back index entry for %s is %q, expected %q", docid, oldkey,
			expected)
	}

	var key []byte
	switch m.op {
	case opUpsert:
		key = secondaryKey(m.value, m.pad, docid)
	case opUnchanged:
		key = oldkey
	case opMissing, opDelete:
		key = nil
	}

	if oldkey != nil {
		if key != nil && bytes.Equal(oldkey, key) {
			return // unchanged key: skipped
		}
		if err := s.main.DeleteKV(oldkey); err != nil {
			s.fail("delete %q from main index: %v", oldkey, err)
		}
		if key == nil {
			if err := s.back.DeleteKV([]byte(docid)); err != nil {
				s.fail("delete %s from back index: %v", docid, err)
			}
		}
	}
	if key == nil {
		delete(s.model, docid)
		return
	}
	if err := s.back.SetKV([]byte(docid), key); err != nil {
		s.fail("set %s in back index: %v", docid, err)
	}
	if err := s.main.SetKV(key, nil); err != nil {
		s.fail("set %q in main index: %v", key, err)
	}
	s.model[docid] = key
}

// applyPrimary applies a mutation to a primary index (the docid is the
// key) the way the indexer's insertPrimaryIndex() and delete() do.
func (s *slice) applyPrimary(m mutation) {
	docid := []byte(docID(m.doc))
	if m.op == opDelete || m.op == opMissing {
		if err := s.main.DeleteKV(docid); err != nil {
			s.fail("delete %s from main index: %v", docid, err)
		}
		delete(s.model, string(docid))
		return
	}
	exists := s.getKV(s.main, "main index", docid) != nil
	if _, expected := s.model[string(docid)]; exists != expected {
		s.fail("main index entry for %s exists: %v, expected: %v", docid,
			exists, expected)
	}
	if !exists {
		if err := s.main.SetKV(docid, nil); err != nil {
			s.fail("set %s in main index: %v", docid, err)
		}
	}
	s.model[string(docid)] = docid
}

func (s *slice) lastSeqNum(kvs *forestdb.KVStore, what string) forestdb.SeqNum {
	info, err := kvs.Info()
	if err != nil {
		s.fail("info for %s: %v", what, err)
		return 0
	}
	return info.LastSeqNum()
}

// writeSnapshotList stores the list of persisted snapshots in the
// default KV store (updateSnapshotsMeta).
func (s *slice) writeSnapshotList() {
	value, err := json.Marshal(s.infos)
	if err != nil {
		s.fail("encode snapshot list: %v", err)
		return
	}
	s.metaLock.Lock()
	defer s.metaLock.Unlock()
	if err := s.meta.SetKV(snapshotListKey, value); err != nil {
		s.fail("store snapshot list: %v", err)
	}
}

// readSnapshotList reads the list of persisted snapshots from the
// default KV store (getSnapshotsMeta).
func (s *slice) readSnapshotList() ([]snapshotInfo, error) {
	s.metaLock.Lock()
	value, err := s.meta.GetKV(snapshotListKey)
	s.metaLock.Unlock()
	if errors.Is(err, forestdb.FDB_RESULT_KEY_NOT_FOUND) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var infos []snapshotInfo
	if err := json.Unmarshal(value, &infos); err != nil {
		return nil, fmt.Errorf("decode snapshot list: %w", err)
	}
	return infos, nil
}

// createSnapshot creates a new snapshot for the readers (NewSnapshot
// followed by the snapshot open done by the indexer's storage manager).
// A persisted snapshot is committed to disk first.
func (s *slice) createSnapshot(commit bool) {
	info := snapshotInfo{
		ID:      s.nextSnap,
		MainSeq: s.lastSeqNum(s.main, "main index"),
	}
	s.nextSnap++
	if !s.primary {
		info.BackSeq = s.lastSeqNum(s.back, "back index")
	}

	expected := s.model.clone()
	seq := inMemorySeq
	if commit {
		// the seqnum of the update of the snapshot list below
		info.MetaSeq = s.lastSeqNum(s.meta, "default") + 1
		s.infos = append(s.infos, info)
		if len(s.infos) > s.opts.maxRollbacks {
			delete(s.persisted, s.infos[0].ID)
			s.infos = s.infos[1:]
		}
		s.writeSnapshotList()
		if err := s.dbfile.Commit(forestdb.COMMIT_MANUAL_WAL_FLUSH); err != nil {
			s.fail("commit: %v", err)
		}
		s.persisted[info.ID] = expected
		seq = info.MainSeq
		s.stats.commits.Add(1)
	}

	handle, err := s.main.SnapshotOpen(seq)
	if err != nil {
		s.fail("open snapshot (seq %d): %v", seq, err)
		return
	}
	snap := &snapshot{
		slice:     s,
		main:      handle,
		seq:       seq,
		committed: commit,
		expected:  expected,
	}
	snap.refs.Store(1) // the reference held by s.latest
	s.stats.snapshots.Add(1)

	s.snapLock.Lock()
	old := s.latest
	s.latest = snap
	s.snapLock.Unlock()
	if old != nil {
		old.release()
	}
}

// acquireSnapshot returns the latest snapshot with a reference held, or
// nil if there is none.
func (s *slice) acquireSnapshot() *snapshot {
	s.snapLock.Lock()
	defer s.snapLock.Unlock()
	if s.latest != nil {
		s.latest.refs.Add(1)
	}
	return s.latest
}

// rollback rolls the main, back and meta KV stores back to the given
// persisted snapshot (fdbSlice.Rollback), and commits.
//
// Every commit and every rollback of a KV store writes a DB header (and
// so may ForestDB itself when it flushes the WAL), and ForestDB only keeps
// the last -keepheaders headers (by default the indexer's setting of
// -maxrollbacks+1), so the indexer's list of persisted snapshots may
// contain snapshots it can no longer roll back to. As the indexer does,
// such a rollback falls back to a rollback to zero (a rebuild of the
// index). A failing rollback to a snapshot whose header still exists is
// an error.
func (s *slice) rollback(info snapshotInfo) {
	available := s.hasCommitMarker("", info.MetaSeq)
	mainBefore := s.hasCommitMarker("main", info.MainSeq)
	handle := func(what string, seq forestdb.SeqNum, err error) {
		if errors.Is(err, forestdb.FDB_RESULT_NO_DB_INSTANCE) && !available {
			if s.stats.verbose {
				log.Printf("partition %d: snapshot %d is gone, rolling "+
					"back to zero", s.id, info.ID)
			}
			s.stats.rollbackFallbacks.Add(1)
		} else {
			s.fail("rollback %s to %d (snapshot %d; commit marker for "+
				"default seqnum %d exists: %v; marker for main seqnum %d "+
				"existed before the rollback: %v, exists now: %v): %v", what,
				seq, info.ID, info.MetaSeq, available, info.MainSeq,
				mainBefore, s.hasCommitMarker("main", info.MainSeq), err)
		}
		// Some of the KV stores may have been rolled back already: start
		// over (as the indexer does).
		s.rollbackToZero()
	}
	if err := s.meta.Rollback(info.MetaSeq); err != nil {
		handle("default", info.MetaSeq, err)
		return
	}
	if err := s.main.Rollback(info.MainSeq); err != nil {
		handle("main index", info.MainSeq, err)
		return
	}
	if !s.primary {
		if err := s.back.Rollback(info.BackSeq); err != nil {
			handle("back index", info.BackSeq, err)
			return
		}
	}
	// drop the more recent snapshots
	for len(s.infos) > 0 && s.infos[len(s.infos)-1].ID != info.ID {
		delete(s.persisted, s.infos[len(s.infos)-1].ID)
		s.infos = s.infos[:len(s.infos)-1]
	}
	s.writeSnapshotList()
	if err := s.dbfile.Commit(forestdb.COMMIT_MANUAL_WAL_FLUSH); err != nil {
		s.fail("commit after rollback: %v", err)
	}
	s.model = s.persisted[info.ID].clone()
	s.stats.rollbacks.Add(1)
}

// hasCommitMarker returns true if the file still has a header where the
// named KV store ("" for the default one) has the given seqnum.
func (s *slice) hasCommitMarker(kvs string, seq forestdb.SeqNum) bool {
	markers, err := s.dbfile.GetAllSnapMarkers()
	if err != nil {
		s.fail("get snapshot markers: %v", err)
		return false
	}
	defer markers.FreeSnapMarkers()
	for _, snap := range markers.SnapInfoList() {
		for _, cm := range snap.GetKvsCommitMarkers() {
			if cm.GetKvStoreName() == kvs && cm.GetSeqNum() == seq {
				return true
			}
		}
	}
	return false
}

// rollbackToRandomSnapshot rolls back to one of the persisted snapshots
// (as when a DCP stream rolls back).
func (s *slice) rollbackToRandomSnapshot() {
	if len(s.infos) == 0 || s.rnd.IntN(10) == 0 {
		s.rollbackToZero()
		if s.stats.verbose {
			log.Printf("partition %d: rolled back to zero", s.id)
		}
	} else {
		info := s.infos[s.rnd.IntN(len(s.infos))]
		s.rollback(info)
		if s.stats.verbose {
			log.Printf("partition %d: rolled back to snapshot %d", s.id,
				info.ID)
		}
	}
	s.createSnapshot(false)
}

// restart closes and reopens all handles (as an indexer restart does),
// and recovers to the latest persisted snapshot.
func (s *slice) restart() {
	s.lifecycle.Lock()
	defer s.lifecycle.Unlock()
	s.compactLock.Lock()
	defer s.compactLock.Unlock()

	s.snapLock.Lock()
	old := s.latest
	s.latest = nil
	s.snapLock.Unlock()
	if old != nil {
		old.release()
	}
	s.openSnapshots.Wait()
	s.statLock.Lock()
	s.closeHandles()
	err := s.open()
	s.statLock.Unlock()
	if err != nil {
		s.fail("reopen: %v", err)
		return
	}
	infos, err := s.readSnapshotList()
	if err != nil {
		s.fail("read snapshot list after restart: %v", err)
		return
	}
	if !slices.Equal(infos, s.infos) {
		s.fail("snapshot list after restart is %v, expected %v", infos,
			s.infos)
	}
	if len(s.infos) > 0 {
		// The uncommitted mutations are lost; recover to the latest
		// persisted snapshot.
		s.rollback(s.infos[len(s.infos)-1])
	} else {
		s.model = make(model)
	}
	s.stats.restarts.Add(1)
	if s.stats.verbose {
		log.Printf("partition %d: restarted", s.id)
	}
	s.createSnapshot(false)
}

// rollbackToZero empties the index, including the list of persisted
// snapshots (RollbackToZero).
func (s *slice) rollbackToZero() {
	for _, kvs := range []*forestdb.KVStore{s.meta, s.main, s.back} {
		if kvs == nil {
			continue
		}
		if err := kvs.Rollback(0); err != nil {
			s.fail("rollback to zero: %v", err)
		}
	}
	if err := s.dbfile.Commit(forestdb.COMMIT_MANUAL_WAL_FLUSH); err != nil {
		s.fail("commit after rollback to zero: %v", err)
	}
	s.model = make(model)
	s.infos = nil
	clear(s.persisted)
	s.stats.rollbacks.Add(1)
}

// compact compacts the file up to the newest snapshot marker older than
// the oldest persisted snapshot, using the separate compaction handle
// (fdbSlice.Compact), while the writer and the readers continue. If
// cancel is set the compaction is cancelled after a random delay.
func (s *slice) compact(rnd *rand.Rand, cancel bool) {
	s.compactLock.Lock()
	defer s.compactLock.Unlock()

	infos, err := s.readSnapshotList()
	if err != nil {
		s.fail("read snapshot list for compaction: %v", err)
		return
	}
	if len(infos) == 0 {
		return
	}
	metaSeq := infos[0].MetaSeq

	markers, err := s.compactFd.GetAllSnapMarkers()
	if err != nil {
		s.fail("get snapshot markers: %v", err)
		return
	}
	defer markers.FreeSnapMarkers()

	var marker *forestdb.SnapMarker
search:
	for _, snap := range markers.SnapInfoList() {
		for _, cm := range snap.GetKvsCommitMarkers() {
			if cm.GetKvStoreName() == "" && cm.GetSeqNum() < metaSeq {
				marker = snap.GetSnapMarker()
				break search
			}
		}
	}
	if marker == nil {
		if s.stats.verbose {
			var seqs []string
			for _, snap := range markers.SnapInfoList() {
				for _, cm := range snap.GetKvsCommitMarkers() {
					seqs = append(seqs, fmt.Sprintf("%q:%d", cm.GetKvStoreName(), cm.GetSeqNum()))
				}
			}
			log.Printf("partition %d: no snapshot marker before default seqnum %d to compact up to (markers %v)", s.id, metaSeq, seqs)
		}
		return
	}

	newfile := s.filename(s.fileNo + 1)
	_ = os.Remove(newfile)

	done := make(chan struct{})
	var cancelled sync.WaitGroup
	if cancel {
		delay := time.Duration(rnd.Int64N(int64(50 * time.Millisecond)))
		cancelled.Add(1)
		go func() {
			defer cancelled.Done()
			select {
			case <-time.After(delay):
				// fails if the compaction already finished
				_ = s.compactFd.CancelCompact()
			case <-done:
			}
		}()
	}
	err = s.compactFd.CompactUpto(newfile, marker)
	close(done)
	cancelled.Wait()

	if errors.Is(err, forestdb.FDB_RESULT_COMPACTION_CANCELLATION) ||
		errors.Is(err, forestdb.FDB_RESULT_FAIL_BY_ROLLBACK) {
		// cancelled, or aborted by a rollback
		if s.stats.verbose {
			log.Printf("partition %d: compaction to %s aborted: %v", s.id,
				newfile, err)
		}
		s.stats.compactionsCancelled.Add(1)
		return
	}
	if err != nil {
		s.fail("compact to %s: %v", newfile, err)
		return
	}
	s.fileNo++
	s.currfile = newfile
	s.stats.compactions.Add(1)
	if s.stats.verbose {
		log.Printf("partition %d: compacted to %s", s.id, newfile)
	}

	// The other handles follow the compacted file, but the read only
	// handle used for the stats is reopened (as the indexer does).
	statConfig := s.config()
	statConfig.SetOpenFlags(forestdb.OPEN_FLAG_RDONLY)
	s.statLock.Lock()
	defer s.statLock.Unlock()
	if err := s.statFd.Close(); err != nil {
		s.fail("close stat file: %v", err)
	}
	if s.statFd, err = forestdb.Open(s.currfile, statConfig); err != nil {
		s.fail("reopen stat file %s: %v", s.currfile, err)
	}
}

// spaceUsed returns the estimated space used (for the statistics).
func (s *slice) spaceUsed() int {
	s.statLock.Lock()
	defer s.statLock.Unlock()
	return s.statFd.EstimateSpaceUsed()
}
