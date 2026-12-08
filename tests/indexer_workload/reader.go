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
	"errors"
	"math/rand/v2"
	"time"

	forestdb "github.com/couchbase/forestdb/tests/indexer_workload/fdb"
)

// scanKind is the kind of scan a reader performs.
type scanKind int

func (k scanKind) String() string {
	return [...]string{"full", "range", "seek"}[k]
}

const (
	scanFull  scanKind = iota // all entries (SeekFirst)
	scanRange                 // a range of secondary keys
	scanSeek                  // a range, after seeking into it
)

// read runs a reader (a query scanning the index) until stop is closed:
// it clones the latest snapshot (as the indexer's ForestDBIterator does),
// scans it with an iterator, and checks the result against the content
// the snapshot was created with.
func (s *slice) read(rnd *rand.Rand, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}
		s.lifecycle.RLock()
		snap := s.acquireSnapshot()
		if snap == nil {
			s.lifecycle.RUnlock()
			time.Sleep(time.Millisecond)
			continue
		}
		s.scan(rnd, snap)
		snap.release()
		s.lifecycle.RUnlock()
	}
}

func (s *slice) scan(rnd *rand.Rand, snap *snapshot) {
	clone, err := snap.main.SnapshotClone(snap.seq)
	if err != nil {
		s.fail("clone snapshot (seq %d): %v", snap.seq, err)
		return
	}
	defer func() {
		if err := clone.Close(); err != nil {
			s.fail("close cloned snapshot: %v", err)
		}
	}()

	var kind scanKind
	switch n := rnd.IntN(10); {
	case n == 0:
		kind = scanFull
	case n < 8:
		kind = scanRange
	default:
		kind = scanSeek
	}

	var start, end []byte
	if kind == scanFull || s.primary {
		start = []byte{}
		if s.primary && kind != scanFull {
			low := rnd.IntN(s.opts.docs)
			high := min(low+rnd.IntN(s.opts.docs/10+1), s.opts.docs-1)
			start = []byte(docID(low))
			end = []byte(docID(high))
		}
	} else {
		low := rnd.IntN(s.opts.keyspace)
		high := min(low+rnd.IntN(s.opts.keyspace/10+1), s.opts.keyspace-1)
		start = rangeStart(low)
		end = rangeEnd(high)
	}

	expected := snap.expectedRange(start, end)
	it, err := clone.IteratorInit(start, end, forestdb.ITR_NO_DELETES)
	if err != nil {
		if errors.Is(err, forestdb.FDB_RESULT_ITERATOR_FAIL) {
			if len(expected) != 0 {
				s.fail("iterator init failed for %q-%q but %d keys expected",
					start, end, len(expected))
			}
			return
		}
		s.fail("iterator init %q-%q: %v", start, end, err)
		return
	}
	defer func() {
		if err := it.Close(); err != nil {
			s.fail("close iterator: %v", err)
		}
	}()

	if kind == scanSeek && len(expected) > 0 {
		// Seek to a key in the range, which may not exist. (Seeking to a
		// key before the start key of the iterator fails.)
		target := bytes.Clone(expected[rnd.IntN(len(expected))])
		if rnd.IntN(2) == 0 {
			target[len(target)-1]--
			if bytes.Compare(target, start) < 0 {
				target = start
			}
		}
		err := it.Seek(target, forestdb.FDB_ITR_SEEK_HIGHER)
		if err != nil && !errors.Is(err, forestdb.FDB_RESULT_ITERATOR_FAIL) {
			s.fail("seek to %q: %v", target, err)
			return
		}
		skip := 0
		for skip < len(expected) && bytes.Compare(expected[skip], target) < 0 {
			skip++
		}
		expected = expected[skip:]
		if err != nil && len(expected) > 0 {
			s.fail("seek to %q in %q-%q of snapshot (seq %d) failed with %v, "+
				"but %d keys expected from %q (target exists: %v)", target,
				start, end, snap.seq, err, len(expected), expected[0],
				bytes.Equal(expected[0], target))
			return
		}
	}

	found := 0
	for {
		doc, err := it.Get()
		if errors.Is(err, forestdb.FDB_RESULT_ITERATOR_FAIL) {
			break
		}
		if err != nil {
			s.fail("iterator get: %v", err)
			return
		}
		key := doc.Key()
		doc.Close()
		if found >= len(expected) {
			s.fail("%v scan %q-%q of snapshot (seq %d, committed %v) returned "+
				"unexpected key %q after %d keys", kind, start, end, snap.seq,
				snap.committed, key, found)
			return
		}
		if !bytes.Equal(key, expected[found]) {
			s.fail("%v scan %q-%q of snapshot (seq %d, committed %v) returned "+
				"%q, expected %q (key %d)", kind, start, end, snap.seq,
				snap.committed, key, expected[found], found)
			return
		}
		found++
		if err := it.Next(); err != nil {
			if errors.Is(err, forestdb.FDB_RESULT_ITERATOR_FAIL) {
				break
			}
			s.fail("iterator next: %v", err)
			return
		}
	}
	if found != len(expected) {
		s.fail("%v scan %q-%q of snapshot (seq %d, committed %v) returned %d "+
			"keys, expected %d (first missing %q)", kind, start, end, snap.seq,
			snap.committed, found, len(expected), expected[found])
		return
	}
	s.stats.scans.Add(1)
	s.stats.scannedKeys.Add(int64(found))
}
