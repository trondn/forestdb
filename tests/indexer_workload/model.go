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
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	forestdb "github.com/couchbase/forestdb/tests/indexer_workload/fdb"
)

// model is the expected content of a partition: docid -> main index key
// (for a primary index the main index key is the docid itself).
type model map[string][]byte

func (m model) clone() model {
	rv := make(model, len(m))
	for docid, key := range m {
		rv[docid] = key
	}
	return rv
}

// docID returns the document id for document number n.
func docID(n int) string {
	return fmt.Sprintf("doc-%08d", n)
}

// secondaryKey builds the main index key of a secondary index entry the
// way the indexer does: the encoded secondary key followed by the docid
// (so entries with the same secondary key are unique). The secondary key
// is a zero padded number (so a range of numbers is a range of keys)
// followed by padding of a variable length to vary the key size.
func secondaryKey(value int, pad int, docid string) []byte {
	key := make([]byte, 0, 8+pad+1+len(docid))
	key = fmt.Appendf(key, "%08d", value)
	for i := 0; i < pad; i++ {
		key = append(key, byte('a'+(value+i)%26))
	}
	key = append(key, 0)
	return append(key, docid...)
}

// rangeStart and rangeEnd return the (inclusive) start and end keys used
// to scan the entries with secondary key values in [low, high].
func rangeStart(low int) []byte {
	return fmt.Appendf(nil, "%08d", low)
}

func rangeEnd(high int) []byte {
	return append(fmt.Appendf(nil, "%08d", high), 0xff)
}

// snapshotInfo is what the indexer stores in the "default" KV store for
// every persisted snapshot, so it can roll back to it.
type snapshotInfo struct {
	ID      uint64          `json:"id"`
	MainSeq forestdb.SeqNum `json:"mainSeq"`
	BackSeq forestdb.SeqNum `json:"backSeq"`
	MetaSeq forestdb.SeqNum `json:"metaSeq"`
}

// snapshot is a snapshot of the main index which readers scan, together
// with the expected content at the time it was created.
type snapshot struct {
	slice     *slice
	main      *forestdb.KVStore
	seq       forestdb.SeqNum // FDB_SNAPSHOT_INMEM or the main seqnum
	committed bool
	expected  model

	once   sync.Once
	sorted [][]byte

	refs atomic.Int32
}

// keys returns the expected main index keys of the snapshot, sorted.
func (s *snapshot) keys() [][]byte {
	s.once.Do(func() {
		s.sorted = make([][]byte, 0, len(s.expected))
		for _, key := range s.expected {
			s.sorted = append(s.sorted, key)
		}
		slices.SortFunc(s.sorted, bytes.Compare)
	})
	return s.sorted
}

// expectedRange returns the expected keys k with start <= k <= end (a nil
// end means no upper limit).
func (s *snapshot) expectedRange(start, end []byte) [][]byte {
	keys := s.keys()
	first, _ := slices.BinarySearchFunc(keys, start, bytes.Compare)
	last := len(keys)
	if end != nil {
		last, _ = slices.BinarySearchFunc(keys, end, bytes.Compare)
		if last < len(keys) && bytes.Equal(keys[last], end) {
			last++
		}
	}
	if first > last {
		return nil
	}
	return keys[first:last]
}

// release drops a reference to the snapshot, closing it (in the
// background, as the indexer does) when it was the last one.
func (s *snapshot) release() {
	if s.refs.Add(-1) == 0 {
		s.slice.openSnapshots.Add(1)
		go func() {
			defer s.slice.openSnapshots.Done()
			if err := s.main.Close(); err != nil {
				s.slice.fail("closing snapshot (seq %d): %v", s.seq, err)
			}
		}()
	}
}
