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

// forestdb_indexer_workload exercises ForestDB the way the Couchbase
// secondary indexer (GSI) does with its ForestDB storage (through the same
// Go bindings), and verifies everything it reads against a model of the
// expected content.
//
// Every partition is a ForestDB file with a main index, a back index and
// the snapshot list in the default KV store, written by a single writer
// goroutine which applies a stream of document mutations. Snapshots are
// created every -inmem interval (in-memory) and every -persist interval
// (committed), concurrent readers clone the latest snapshot and scan it
// with iterators, the file is compacted in the background (with some of
// the compactions cancelled), and the partitions are rolled back and
// restarted (closed and reopened) from time to time. At the end all
// partitions are reopened and their content verified.
package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"time"

	forestdb "github.com/couchbase/forestdb/tests/indexer_workload/fdb"
)

type options struct {
	dir            string
	duration       time.Duration
	partitions     int
	primary        int
	docs           int
	keyspace       int
	maxPad         int
	readers        int
	queueSize      int
	inmem          time.Duration
	persist        time.Duration
	compact        time.Duration
	cancelProb     float64
	rollback       time.Duration
	restart        time.Duration
	bufferCache    uint64
	walSize        uint64
	maxRollbacks   int
	keepHeaders    int
	fullCompaction bool
	seed           uint64
	keep           bool
	statsInterval  time.Duration
	verbose        bool
}

type stats struct {
	verbose              bool
	mutations            atomic.Int64
	snapshots            atomic.Int64
	commits              atomic.Int64
	scans                atomic.Int64
	scannedKeys          atomic.Int64
	compactions          atomic.Int64
	compactionsCancelled atomic.Int64
	rollbacks            atomic.Int64
	rollbackFallbacks    atomic.Int64
	restarts             atomic.Int64
	failures             atomic.Int64
}

// fail reports a verification or ForestDB error. The first errors are
// logged; the run continues, but exits with a failure.
func (st *stats) fail(format string, args ...any) {
	if n := st.failures.Add(1); n <= 20 {
		log.Printf("ERROR: "+format, args...)
	} else if n == 21 {
		log.Printf("ERROR: too many errors, not logging any more")
	}
}

func (st *stats) String() string {
	return fmt.Sprintf("mutations %d, snapshots %d (commits %d), scans %d "+
		"(%d keys), compactions %d (cancelled %d), rollbacks %d (%d to "+
		"zero as the snapshot was gone), restarts %d, errors %d",
		st.mutations.Load(), st.snapshots.Load(), st.commits.Load(),
		st.scans.Load(), st.scannedKeys.Load(), st.compactions.Load(),
		st.compactionsCancelled.Load(), st.rollbacks.Load(),
		st.rollbackFallbacks.Load(), st.restarts.Load(), st.failures.Load())
}

func parseOptions() *options {
	o := &options{}
	flag.StringVar(&o.dir, "dir", "indexer_workload.data",
		"directory for the database files (removed at start)")
	flag.DurationVar(&o.duration, "duration", 30*time.Second,
		"how long to run the workload")
	flag.IntVar(&o.partitions, "partitions", 4,
		"number of index partitions (ForestDB files)")
	flag.IntVar(&o.primary, "primary", 1,
		"how many of the partitions are primary indexes")
	flag.IntVar(&o.docs, "docs", 20000, "number of documents per partition")
	flag.IntVar(&o.keyspace, "keyspace", 2000,
		"number of distinct secondary key values")
	flag.IntVar(&o.maxPad, "maxpad", 64,
		"maximum padding added to the secondary keys")
	flag.IntVar(&o.readers, "readers", 4, "number of readers per partition")
	flag.IntVar(&o.queueSize, "queue", 1000,
		"size of the mutation queue of each partition")
	flag.DurationVar(&o.inmem, "inmem", 200*time.Millisecond,
		"in-memory snapshot interval")
	flag.DurationVar(&o.persist, "persist", 5*time.Second,
		"persisted snapshot (commit) interval")
	flag.DurationVar(&o.compact, "compact", 3*time.Second,
		"compaction interval (0 disables compaction)")
	flag.Float64Var(&o.cancelProb, "cancel", 0.25,
		"probability that a compaction is cancelled")
	flag.DurationVar(&o.rollback, "rollback", 10*time.Second,
		"average rollback interval per partition (0 disables rollbacks)")
	flag.DurationVar(&o.restart, "restart", 15*time.Second,
		"average restart interval per partition (0 disables restarts)")
	flag.Uint64Var(&o.bufferCache, "buffercache", 64<<20,
		"ForestDB buffer cache size")
	flag.Uint64Var(&o.walSize, "wal", 4096, "WAL threshold")
	flag.IntVar(&o.maxRollbacks, "maxrollbacks", 5,
		"number of persisted snapshots kept for rollback")
	flag.IntVar(&o.keepHeaders, "keepheaders", 0,
		"number of DB headers ForestDB keeps (0 means the indexer's "+
			"setting, -maxrollbacks+1; more makes compaction possible "+
			"more often)")
	flag.BoolVar(&o.fullCompaction, "fullcompaction", false,
		"use the indexer's \"full\" compaction mode (no block reuse)")
	flag.Uint64Var(&o.seed, "seed", 0,
		"random seed (0 picks one, which is printed)")
	flag.BoolVar(&o.keep, "keep", false,
		"keep the database files when the run succeeds")
	flag.DurationVar(&o.statsInterval, "stats", 5*time.Second,
		"interval between progress reports (0 disables them)")
	flag.BoolVar(&o.verbose, "v", false, "log rollbacks and restarts")
	flag.Parse()

	if o.partitions < 1 || o.docs < 1 || o.keyspace < 1 || o.readers < 0 ||
		o.maxRollbacks < 1 || o.primary < 0 || o.primary > o.partitions {
		fmt.Fprintln(os.Stderr, "invalid options")
		flag.Usage()
		os.Exit(2)
	}
	if o.keepHeaders == 0 {
		o.keepHeaders = o.maxRollbacks + 1
	}
	if o.keepHeaders > 255 {
		fmt.Fprintln(os.Stderr, "-keepheaders must be at most 255")
		os.Exit(2)
	}
	if o.seed == 0 {
		o.seed = rand.Uint64()
	}
	return o
}

// randomInterval returns an interval randomly distributed around avg.
func randomInterval(rnd *rand.Rand, avg time.Duration) time.Duration {
	return avg/2 + time.Duration(rnd.Int64N(int64(avg)))
}

// generate sends document mutations to the partition (as the projector
// and the indexer's mutation queue do) until stop is closed.
func (s *slice) generate(rnd *rand.Rand, stop <-chan struct{}) {
	for {
		m := mutation{doc: rnd.IntN(s.opts.docs)}
		switch n := rnd.IntN(100); {
		case n < 75:
			m.op = opUpsert
			m.value = rnd.IntN(s.opts.keyspace)
			m.pad = rnd.IntN(s.opts.maxPad + 1)
		case n < 85:
			m.op = opUnchanged
		case n < 90:
			m.op = opMissing
		default:
			m.op = opDelete
		}
		select {
		case s.cmdCh <- m:
		case <-stop:
			return
		}
	}
}

// timekeeper triggers the snapshots, rollbacks and restarts of the
// partition (as the indexer's timekeeper and storage manager do).
func (s *slice) timekeeper(rnd *rand.Rand, stop <-chan struct{}) {
	send := func(cmd any, done chan struct{}) bool {
		select {
		case s.cmdCh <- cmd:
		case <-stop:
			return false
		}
		select {
		case <-done:
			return true
		case <-stop:
			return false
		}
	}

	inmem := time.NewTicker(s.opts.inmem)
	defer inmem.Stop()
	nextPersist := time.Now().Add(s.opts.persist)
	never := time.Now().Add(100 * 365 * 24 * time.Hour)
	nextRollback, nextRestart := never, never
	if s.opts.rollback > 0 {
		nextRollback = time.Now().Add(randomInterval(rnd, s.opts.rollback))
	}
	if s.opts.restart > 0 {
		nextRestart = time.Now().Add(randomInterval(rnd, s.opts.restart))
	}

	for {
		select {
		case <-stop:
			return
		case now := <-inmem.C:
			var ok bool
			switch {
			case now.After(nextRestart):
				done := make(chan struct{})
				ok = send(restartRequest{done: done}, done)
				nextRestart = now.Add(randomInterval(rnd, s.opts.restart))
			case now.After(nextRollback):
				done := make(chan struct{})
				ok = send(rollbackRequest{done: done}, done)
				nextRollback = now.Add(randomInterval(rnd, s.opts.rollback))
			default:
				commit := now.After(nextPersist)
				if commit {
					nextPersist = now.Add(s.opts.persist)
				}
				done := make(chan struct{})
				ok = send(snapshotRequest{commit: commit, done: done}, done)
			}
			if !ok {
				return
			}
		}
	}
}

// compactor compacts the partition every -compact interval until stop is
// closed.
func (s *slice) compactor(rnd *rand.Rand, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		case <-time.After(randomInterval(rnd, s.opts.compact)):
			s.compact(rnd, rnd.Float64() < s.opts.cancelProb)
			_ = s.spaceUsed()
		}
	}
}

// verify reopens the partition after it was closed, and checks that the
// main index, the back index and the snapshot list have the content of
// the last persisted snapshot.
func (s *slice) verify() {
	if err := s.open(); err != nil {
		s.fail("reopen for verification: %v", err)
		return
	}
	defer s.closeHandles()

	infos, err := s.readSnapshotList()
	if err != nil {
		s.fail("read snapshot list: %v", err)
	} else if len(infos) == 0 || infos[len(infos)-1] != s.infos[len(s.infos)-1] {
		s.fail("snapshot list after reopen is %v, expected %v", infos, s.infos)
	}

	snap := &snapshot{expected: s.model}
	expected := snap.keys()
	it, err := s.main.IteratorInit([]byte{}, nil, forestdb.ITR_NO_DELETES)
	if err != nil {
		s.fail("iterator init on main index: %v", err)
		return
	}
	found, mismatches := 0, 0
	for {
		doc, err := it.Get()
		if err != nil {
			break
		}
		key := doc.Key()
		doc.Close()
		if found >= len(expected) || string(key) != string(expected[found]) {
			if mismatches == 0 {
				var want []byte
				if found < len(expected) {
					want = expected[found]
				}
				s.fail("main index key %d is %q, expected %q", found, key, want)
			}
			mismatches++
		}
		found++
		if it.Next() != nil {
			break
		}
	}
	_ = it.Close()
	if found != len(expected) || mismatches > 0 {
		s.fail("main index has %d keys (%d not as expected), expected %d",
			found, mismatches, len(expected))
	}

	if s.primary {
		return
	}
	for docid, key := range s.model {
		value, err := s.back.GetKV([]byte(docid))
		if err != nil || string(value) != string(key) {
			s.fail("back index entry for %s is %q (%v), expected %q", docid,
				value, err, key)
			return
		}
	}
	info, err := s.back.Info()
	if err != nil {
		s.fail("back index info: %v", err)
	} else if info.DocCount() != uint64(len(s.model)) {
		s.fail("back index has %d documents, expected %d", info.DocCount(),
			len(s.model))
	}
}

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	opts := parseOptions()
	st := &stats{verbose: opts.verbose}
	log.Printf("seed %d, %d partitions (%d primary), %d documents, %d "+
		"readers per partition, duration %v", opts.seed, opts.partitions,
		opts.primary, opts.docs, opts.readers, opts.duration)

	if err := os.RemoveAll(opts.dir); err != nil {
		log.Fatalf("remove %s: %v", opts.dir, err)
	}

	parts := make([]*slice, opts.partitions)
	for i := range parts {
		var err error
		primary := i < opts.primary
		if parts[i], err = newSlice(i, primary, opts, st); err != nil {
			log.Fatalf("partition %d: %v", i, err)
		}
	}

	stop := make(chan struct{})
	var writers, workers sync.WaitGroup
	for _, s := range parts {
		rnd := func(stream uint64) *rand.Rand {
			return rand.New(rand.NewPCG(opts.seed, uint64(s.id)<<8|stream))
		}
		writers.Add(1)
		go s.run(&writers)
		workers.Go(func() { s.generate(rnd(1), stop) })
		workers.Go(func() { s.timekeeper(rnd(2), stop) })
		if opts.compact > 0 {
			workers.Go(func() { s.compactor(rnd(3), stop) })
		}
		for r := 0; r < opts.readers; r++ {
			workers.Go(func() { s.read(rnd(uint64(16+r)), stop) })
		}
	}

	end := time.After(opts.duration)
	var tick <-chan time.Time
	if opts.statsInterval > 0 {
		ticker := time.NewTicker(opts.statsInterval)
		defer ticker.Stop()
		tick = ticker.C
	}
running:
	for {
		select {
		case <-end:
			break running
		case <-tick:
			log.Printf("%v", st)
		}
	}

	close(stop)
	workers.Wait()
	// Persist a final snapshot (the writer executes the commands in
	// order, so it is after all mutations), stop the writers and close
	// everything.
	for _, s := range parts {
		done := make(chan struct{})
		s.cmdCh <- snapshotRequest{commit: true, done: done}
		<-done
		close(s.cmdCh)
	}
	writers.Wait()
	for _, s := range parts {
		s.snapLock.Lock()
		if s.latest != nil {
			s.latest.release()
			s.latest = nil
		}
		s.snapLock.Unlock()
		s.openSnapshots.Wait()
		s.closeHandles()
	}

	log.Printf("verifying the content after reopening the files")
	for _, s := range parts {
		s.verify()
	}
	if err := forestdb.Shutdown(); err != nil {
		st.fail("shutdown: %v", err)
	}

	log.Printf("%v", st)
	if st.failures.Load() > 0 {
		log.Printf("FAILED (seed %d)", opts.seed)
		os.Exit(1)
	}
	if !opts.keep {
		_ = os.RemoveAll(opts.dir)
	}
	log.Printf("PASSED")
}
