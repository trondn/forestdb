//  Copyright 2014-Present Couchbase, Inc.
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

package forestdb

import "runtime/debug"

type advLock struct {
	initialized bool
	ch          chan int
}

func newAdvLock() advLock {
	l := advLock{}
	l.Init()
	return l
}

func (l *advLock) Init() {
	if !l.initialized {
		l.ch = make(chan int, 1)
		l.ch <- 1
		l.initialized = true
	}
}

func (l *advLock) Destroy() {
	l.initialized = false
	close(l.ch)
}

func (l *advLock) Lock() {
	printStack := true
loop:
	for {
		select {
		case <-l.ch:
			break loop
		default:
			if printStack {
				Log.Debugf("Unable to acquire lock\n%s", string(debug.Stack()))
				printStack = false
			}
		}
	}
}

func (l *advLock) Unlock() {
	l.ch <- 1
}
