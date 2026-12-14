//go:build unit
// +build unit

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package gocql

import (
	"bytes"
	"context"
	"testing"

	"github.com/gocql/gocql/internal/tests/mock"
)

// TestIterScannerColumnCountChangeAcrossPageTurn covers a schema change landing
// on a page boundary mid-iteration (RESULT_METADATA_CHANGED): iterScanner.cols
// is sized once, when Scanner() is called, but the column count a row must be
// read with comes from iter.meta, which copyPageData replaces when the next
// page is fetched. Left unresized, Next() reads the wrong number of columns off
// the framer — desyncing every later row — and Scan() then indexes cols by the
// new, longer column list.
func TestIterScannerColumnCountChangeAcrossPageTurn(t *testing.T) {
	intCol := func(name string) ColumnInfo {
		return ColumnInfo{Name: name, TypeInfo: NativeType{typ: TypeInt, proto: 4}}
	}
	marshalInt := func(v int32) []byte {
		b, err := Marshal(NativeType{typ: TypeInt, proto: 4}, v)
		if err != nil {
			t.Fatalf("unexpected error from reference Marshal: %v", err)
		}
		return b
	}

	oneColumn := resultMetadata{columns: []ColumnInfo{intCol("a")}, actualColCount: 1}
	twoColumns := resultMetadata{
		columns:        []ColumnInfo{intCol("a"), intCol("b")},
		actualColCount: 2,
	}

	// The first page carries one row of the old schema. The next page is served
	// by a real fetch through iter.next, whose response installs the changed
	// metadata (extra column) and a further row via copyPageData.
	firstFramer := &mock.MockFramer{Data: [][]byte{marshalInt(1)}}
	nextFramer := &mock.MockFramer{Data: [][]byte{
		marshalInt(2), marshalInt(3),
		marshalInt(4), marshalInt(5),
	}}

	conn := &pagingTestConn{
		executeQueryFunc: func(_ context.Context, _ *Query) *Iter {
			return &Iter{
				meta:    twoColumns,
				framer:  nextFramer,
				numRows: 2,
			}
		},
	}

	baseQry := newWarningTestQuery()
	baseQry.conn = conn

	iter := &Iter{
		meta:    oneColumn,
		framer:  firstFramer,
		numRows: 1,
		next:    newNextIter(baseQry, 1),
	}
	defer iter.Close()

	scanner := iter.Scanner()

	if !scanner.Next() {
		t.Fatalf("expected the first row, err: %v", scanner.Err())
	}
	var a int32
	if err := scanner.Scan(&a); err != nil {
		t.Fatalf("first row: %v", err)
	}
	if a != 1 {
		t.Fatalf("first row: got a=%d, want 1", a)
	}

	// The page turn: the first page is exhausted, so the second Next() fetches
	// the next page. Its changed metadata with an extra column is installed by
	// copyPageData, and Next() must resize cols to match before reading.
	if !scanner.Next() {
		t.Fatalf("expected the second row, err: %v", scanner.Err())
	}
	var b, c int32
	if err := scanner.Scan(&b, &c); err != nil {
		t.Fatalf("second row: %v", err)
	}
	if b != 2 || c != 3 {
		t.Fatalf("second row: got b=%d c=%d, want 2 and 3", b, c)
	}

	// A further row on the same (resized) page must read correctly too, proving
	// the resize held and the scanner did not desync from the new schema.
	if !scanner.Next() {
		t.Fatalf("expected the third row, err: %v", scanner.Err())
	}
	var d, e int32
	if err := scanner.Scan(&d, &e); err != nil {
		t.Fatalf("third row: %v", err)
	}
	if d != 4 || e != 5 {
		t.Fatalf("third row: got d=%d e=%d, want 4 and 5", d, e)
	}
}

// TestIterScannerRawColumnsTuple checks that RawColumns keeps a null tuple, a
// tuple of null elements and a tuple with a value apart, which Scan cannot do
// because it expands a tuple into its elements and gives nil for both nulls.
func TestIterScannerRawColumnsTuple(t *testing.T) {
	intType := NativeType{typ: TypeInt, proto: 4}
	tupleType := TupleTypeInfo{
		NativeType: NativeType{typ: TypeTuple, proto: 4},
		Elems:      []TypeInfo{intType, intType},
	}
	meta := resultMetadata{
		columns: []ColumnInfo{
			{Name: "t", TypeInfo: tupleType},
			{Name: "i", TypeInfo: intType},
		},
		actualColCount: 3,
	}

	nullElem := []byte{0xff, 0xff, 0xff, 0xff}
	allNull := append(append([]byte{}, nullElem...), nullElem...)
	oneValue := append([]byte{0, 0, 0, 4, 0, 0, 0, 7}, nullElem...)
	empty := []byte{}

	rows := []struct {
		name  string
		tuple []byte
		col   []byte
	}{
		{name: "null tuple", tuple: nil, col: []byte{0, 0, 0, 1}},
		{name: "all elements null", tuple: allNull, col: nil},
		{name: "one element set", tuple: oneValue, col: empty},
	}

	var data [][]byte
	for _, r := range rows {
		data = append(data, r.tuple, r.col)
	}
	iter := &Iter{meta: meta, framer: &mock.MockFramer{Data: data}, numRows: len(rows)}
	defer iter.Close()

	scanner := iter.Scanner()
	raw, ok := scanner.(RawScanner)
	if !ok {
		t.Fatalf("Scanner returned %T, which is not a RawScanner", scanner)
	}
	if got := raw.RawColumns(); got != nil {
		t.Fatalf("RawColumns before Next = %v, want nil", got)
	}

	for _, want := range rows {
		if !raw.Next() {
			t.Fatalf("%s: no row, err: %v", want.name, raw.Err())
		}
		cols := raw.RawColumns()
		if len(cols) != 2 {
			t.Fatalf("%s: got %d columns, want 2", want.name, len(cols))
		}
		if (cols[0] == nil) != (want.tuple == nil) || !bytes.Equal(cols[0], want.tuple) {
			t.Errorf("%s: tuple = %v, want %v", want.name, cols[0], want.tuple)
		}
		if (cols[1] == nil) != (want.col == nil) || !bytes.Equal(cols[1], want.col) {
			t.Errorf("%s: int = %#v, want %#v", want.name, cols[1], want.col)
		}

		var a, b, c *int32
		if err := raw.Scan(&a, &b, &c); err != nil {
			t.Fatalf("%s: Scan: %v", want.name, err)
		}
		if got := raw.RawColumns(); len(got) != 2 {
			t.Errorf("%s: RawColumns after Scan = %v, want the row", want.name, got)
		}
	}

	if raw.Next() {
		t.Fatal("unexpected extra row")
	}
	if got := raw.RawColumns(); got != nil {
		t.Fatalf("RawColumns after the last row = %v, want nil", got)
	}
	if err := raw.Err(); err != nil {
		t.Fatalf("Err: %v", err)
	}
	if got := raw.RawColumns(); got != nil {
		t.Fatalf("RawColumns after Err = %v, want nil", got)
	}
}
