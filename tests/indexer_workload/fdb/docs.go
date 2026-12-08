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

/*
ForestDB bindings for go

Sample usage (without proper error handling):

	// Open a database
	db, _ := Open("test", nil)

	// Close it properly when we're done
	defer db.Close()

	// Store the document
	doc, _ := NewDoc([]byte("key"), nil, []byte("value"))
	defer doc.Close()
	db.Set(doc)

	// Lookup the document
	doc2, _ := NewDoc([]byte("key"), nil, nil)
	defer doc2.Close()
	db.Get(doc2)

	// Delete the document
	doc3, _ := NewDoc([]byte("key"), nil, nil)
	defer doc3.Close()
	db.Delete(doc3)
*/
package forestdb
