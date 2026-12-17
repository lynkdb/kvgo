// Copyright 2015 Eryx <evorui at gmail dot com>, All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !disable_storage

package pebble

import (
	"bytes"
	"fmt"
	"testing"

	pebblev1 "github.com/cockroachdb/pebble"
	pebblev2 "github.com/cockroachdb/pebble/v2"

	"github.com/lynkdb/kvgo/v2/pkg/storage"
)

func seedV1Store(t *testing.T, dir string, fmv pebblev1.FormatMajorVersion) {
	t.Helper()

	v1Opts := &pebblev1.Options{
		FormatMajorVersion: fmv,
		Levels:             make([]pebblev1.LevelOptions, 7),
	}
	for i := range v1Opts.Levels {
		v1Opts.Levels[i].Compression = pebblev1.SnappyCompression
	}

	db, err := pebblev1.Open(dir, v1Opts)
	if err != nil {
		t.Fatalf("open v1 store (fmv=%d): %v", fmv, err)
	}

	// Flushed SSTable records.
	for i := 0; i < 20; i++ {
		k := []byte(fmt.Sprintf("sst-key-%03d", i))
		v := []byte(fmt.Sprintf("sst-val-%03d", i))
		if err := db.Set(k, v, pebblev1.Sync); err != nil {
			t.Fatalf("v1 set %s: %v", k, err)
		}
	}
	if err := db.Set([]byte("del-single"), []byte("to-delete"), pebblev1.Sync); err != nil {
		t.Fatalf("v1 set del-single: %v", err)
	}
	if err := db.Set([]byte("range-a"), []byte("va"), pebblev1.Sync); err != nil {
		t.Fatalf("v1 set range-a: %v", err)
	}
	if err := db.Set([]byte("range-b"), []byte("vb"), pebblev1.Sync); err != nil {
		t.Fatalf("v1 set range-b: %v", err)
	}
	if err := db.Flush(); err != nil {
		t.Fatalf("v1 flush: %v", err)
	}

	// Unflushed WAL records + point/range deletes.
	for i := 0; i < 10; i++ {
		k := []byte(fmt.Sprintf("wal-key-%03d", i))
		v := []byte(fmt.Sprintf("wal-val-%03d", i))
		if err := db.Set(k, v, pebblev1.Sync); err != nil {
			t.Fatalf("v1 wal set %s: %v", k, err)
		}
	}
	if err := db.Delete([]byte("del-single"), pebblev1.Sync); err != nil {
		t.Fatalf("v1 delete: %v", err)
	}
	if err := db.DeleteRange([]byte("range-a"), []byte("range-z"), pebblev1.Sync); err != nil {
		t.Fatalf("v1 delete range: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("v1 close: %v", err)
	}
}

func verifyMigratedData(t *testing.T, conn storage.Conn) {
	t.Helper()

	for i := 0; i < 20; i++ {
		k := []byte(fmt.Sprintf("sst-key-%03d", i))
		want := []byte(fmt.Sprintf("sst-val-%03d", i))
		rs := conn.Get(k, nil)
		if !rs.OK() || !bytes.Equal(rs.Bytes(), want) {
			t.Fatalf("get %s got (%v, %q), want %q", k, rs.Error(), rs.Bytes(), want)
		}
	}

	for i := 0; i < 10; i++ {
		k := []byte(fmt.Sprintf("wal-key-%03d", i))
		want := []byte(fmt.Sprintf("wal-val-%03d", i))
		rs := conn.Get(k, nil)
		if !rs.OK() || !bytes.Equal(rs.Bytes(), want) {
			t.Fatalf("get %s got (%v, %q), want %q", k, rs.Error(), rs.Bytes(), want)
		}
	}

	for _, deletedKey := range [][]byte{[]byte("del-single"), []byte("range-a"), []byte("range-b")} {
		rs := conn.Get(deletedKey, nil)
		if !rs.NotFound() {
			t.Fatalf("expected NotFound for %s, got ok=%v err=%v", deletedKey, rs.OK(), rs.Error())
		}
	}
}

func verifyConnOperations(t *testing.T, conn storage.Conn) {
	t.Helper()

	if rs := conn.Put(
		[]byte("op-k1"),
		[]byte("op-v1"),
		&storage.WriteOptions{Sync: true},
	); !rs.OK() {
		t.Fatalf("put op-k1: %v", rs.Error())
	}
	if rs := conn.Get([]byte("op-k1"), nil); !rs.OK() || !bytes.Equal(rs.Bytes(), []byte("op-v1")) {
		t.Fatalf("get op-k1: ok=%v err=%v val=%q", rs.OK(), rs.Error(), rs.Bytes())
	}

	batch := conn.NewBatch()
	batch.Put([]byte("op-b1"), []byte("vb1"))
	batch.Put([]byte("op-b2"), []byte("vb2"))
	batch.Delete([]byte("op-k1"))
	if batch.Len() != 3 {
		t.Fatalf("batch len got %d, want 3", batch.Len())
	}
	if rs := batch.Apply(&storage.WriteOptions{Sync: true}); !rs.OK() {
		t.Fatalf("batch apply: %v", rs.Error())
	}
	if rs := conn.Get([]byte("op-k1"), nil); !rs.NotFound() {
		t.Fatalf("expected NotFound for op-k1 after batch delete, got err=%v", rs.Error())
	}

	iter, err := conn.NewIterator(&storage.IterOptions{
		LowerKey: []byte("op-b1"),
		UpperKey: []byte("op-b9"),
	})
	if err != nil {
		t.Fatalf("new iterator: %v", err)
	}
	var count int
	for ok := iter.SeekToFirst(); ok; ok = iter.Next() {
		count++
	}
	if err := iter.Error(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	iter.Release()
	if count != 2 {
		t.Fatalf("iterator count got %d, want 2", count)
	}

	if _, err := conn.SizeOf(
		[]*storage.IterOptions{{LowerKey: []byte("op-"), UpperKey: []byte("op-z")}},
	); err != nil {
		t.Fatalf("SizeOf: %v", err)
	}
	if stats, err := conn.KeyStats(
		&storage.IterOptions{LowerKey: []byte("op-"), UpperKey: []byte("op-z")},
	); err != nil {
		t.Fatalf("KeyStats: %v", err)
	} else if stats.Keys == 0 {
		t.Fatalf("KeyStats expected > 0 keys")
	}
	if err := conn.ExpCompact([]byte("op-"), []byte("op-z")); err != nil {
		t.Fatalf("ExpCompact: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

func TestOpenAndMigrateFromV1(t *testing.T) {
	testCases := []struct {
		name          string
		seedFMV       pebblev1.FormatMajorVersion
		seed          bool
		wantMigrate   bool
		wantBeforeVer uint64
		wantAfterVer  uint64
	}{
		{
			name:          "fresh_empty_dir",
			seed:          false,
			wantMigrate:   false,
			wantBeforeVer: 0,
			wantAfterVer:  uint64(pebblev2.FormatMinSupported),
		},
		{
			name:          "legacy_v1_format_most_compatible",
			seed:          true,
			seedFMV:       pebblev1.FormatDefault,
			wantMigrate:   true,
			wantBeforeVer: uint64(pebblev1.FormatMostCompatible),
			wantAfterVer:  uint64(pebblev1.FormatFlushableIngest),
		},
		{
			name:          "legacy_v1_format_versioned",
			seed:          true,
			seedFMV:       pebblev1.FormatVersioned,
			wantMigrate:   true,
			wantBeforeVer: uint64(pebblev1.FormatVersioned),
			wantAfterVer:  uint64(pebblev1.FormatFlushableIngest),
		},
		{
			name:          "legacy_v1_format_split_user_keys_compacted",
			seed:          true,
			seedFMV:       pebblev1.FormatSplitUserKeysMarkedCompacted,
			wantMigrate:   true,
			wantBeforeVer: uint64(pebblev1.FormatSplitUserKeysMarkedCompacted),
			wantAfterVer:  uint64(pebblev1.FormatFlushableIngest),
		},
		{
			name:          "already_v1_format_13",
			seed:          true,
			seedFMV:       pebblev1.FormatFlushableIngest,
			wantMigrate:   false,
			wantBeforeVer: uint64(pebblev1.FormatFlushableIngest),
			wantAfterVer:  uint64(pebblev1.FormatFlushableIngest),
		},
		{
			name:          "already_v1_format_16",
			seed:          true,
			seedFMV:       pebblev1.FormatVirtualSSTables,
			wantMigrate:   false,
			wantBeforeVer: uint64(pebblev1.FormatVirtualSSTables),
			wantAfterVer:  uint64(pebblev1.FormatVirtualSSTables),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.seed {
				seedV1Store(t, dir, tc.seedFMV)
			}

			needsMig, beforeVer, err := detectLegacyV1Format(dir)
			if err != nil {
				t.Fatalf("detectLegacyV1Format before open: %v", err)
			}
			if needsMig != tc.wantMigrate || beforeVer != tc.wantBeforeVer {
				t.Fatalf("before open got (migrate=%v, ver=%d), want (migrate=%v, ver=%d)",
					needsMig, beforeVer, tc.wantMigrate, tc.wantBeforeVer)
			}

			opts := &storage.Options{
				DataDirectory:   dir,
				WriteBufferSize: 4,
				BlockCacheSize:  4,
				MaxOpenFiles:    100,
			}
			conn, err := storage.Open(storage.DriverV2, opts)
			if err != nil {
				t.Fatalf("storage.Open first: %v", err)
			}

			eng := conn.(*engine)
			if gotFMV := uint64(eng.db.FormatMajorVersion()); gotFMV != tc.wantAfterVer {
				_ = conn.Close()
				t.Fatalf("opened FormatMajorVersion got %d, want %d", gotFMV, tc.wantAfterVer)
			}

			if tc.seed {
				verifyMigratedData(t, conn)
			}
			verifyConnOperations(t, conn)

			if err := conn.Close(); err != nil {
				t.Fatalf("close first: %v", err)
			}

			// Reopen must not require migration again and must preserve all data.
			needsMig, afterVer, err := detectLegacyV1Format(dir)
			if err != nil {
				t.Fatalf("detectLegacyV1Format after close: %v", err)
			}
			if needsMig || afterVer != tc.wantAfterVer {
				t.Fatalf("after close got (migrate=%v, ver=%d), want (migrate=false, ver=%d)",
					needsMig, afterVer, tc.wantAfterVer)
			}

			conn2, err := storage.Open(storage.DriverV2, opts)
			if err != nil {
				t.Fatalf("storage.Open reopen: %v", err)
			}
			defer conn2.Close()

			if tc.seed {
				verifyMigratedData(t, conn2)
			}
			if rs := conn2.Get(
				[]byte("op-b1"),
				nil,
			); !rs.OK() ||
				!bytes.Equal(rs.Bytes(), []byte("vb1")) {
				t.Fatalf("reopen get op-b1 failed: ok=%v err=%v", rs.OK(), rs.Error())
			}
		})
	}
}

func TestCompressionOptions(t *testing.T) {
	testCases := []struct {
		name        string
		compression string
		wantReset   string
	}{
		{name: "default_empty_to_snappy", compression: "", wantReset: "snappy"},
		{name: "explicit_snappy", compression: "snappy", wantReset: "snappy"},
		{name: "explicit_none", compression: "none", wantReset: "none"},
		{name: "explicit_zstd", compression: "zstd", wantReset: "zstd"},
		{name: "unknown_fallback_snappy", compression: "lz4", wantReset: "snappy"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := &storage.Options{
				DataDirectory:   dir,
				WriteBufferSize: 4,
				BlockCacheSize:  4,
				MaxOpenFiles:    100,
				Compression:     tc.compression,
			}
			conn, err := storage.Open(storage.DriverV2, opts)
			if err != nil {
				t.Fatalf("storage.Open: %v", err)
			}
			defer conn.Close()

			if opts.Compression != tc.wantReset {
				t.Fatalf("Reset() compression got %q, want %q", opts.Compression, tc.wantReset)
			}

			if rs := conn.Put(
				[]byte("cmp-k"),
				[]byte("cmp-v"),
				&storage.WriteOptions{Sync: true},
			); !rs.OK() {
				t.Fatalf("Put: %v", rs.Error())
			}
			if err := conn.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			if rs := conn.Get(
				[]byte("cmp-k"),
				nil,
			); !rs.OK() ||
				!bytes.Equal(rs.Bytes(), []byte("cmp-v")) {
				t.Fatalf("Get: ok=%v err=%v", rs.OK(), rs.Error())
			}
		})
	}
}

func BenchmarkPebbleV2(b *testing.B) {
	openBenchDB := func(b *testing.B) storage.Conn {
		b.Helper()
		conn, err := storage.Open(storage.DriverV2, &storage.Options{
			DataDirectory:   b.TempDir(),
			WriteBufferSize: 16,
			BlockCacheSize:  32,
			MaxOpenFiles:    500,
		})
		if err != nil {
			b.Fatalf("storage.Open: %v", err)
		}
		return conn
	}

	b.Run("Put", func(b *testing.B) {
		conn := openBenchDB(b)
		defer conn.Close()
		val := bytes.Repeat([]byte("a"), 256)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := []byte(fmt.Sprintf("k-%016d", i))
			if rs := conn.Put(k, val, nil); !rs.OK() {
				b.Fatalf("Put: %v", rs.Error())
			}
		}
	})

	b.Run("Get", func(b *testing.B) {
		conn := openBenchDB(b)
		defer conn.Close()
		const samples = 1000
		val := bytes.Repeat([]byte("b"), 256)
		for i := 0; i < samples; i++ {
			k := []byte(fmt.Sprintf("k-%016d", i))
			if rs := conn.Put(k, val, nil); !rs.OK() {
				b.Fatalf("Put: %v", rs.Error())
			}
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			k := []byte(fmt.Sprintf("k-%016d", i%samples))
			if rs := conn.Get(k, nil); !rs.OK() {
				b.Fatalf("Get: %v", rs.Error())
			}
		}
	})

	b.Run("BatchWrite", func(b *testing.B) {
		conn := openBenchDB(b)
		defer conn.Close()
		val := bytes.Repeat([]byte("c"), 256)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			batch := conn.NewBatch()
			batch.Put([]byte(fmt.Sprintf("b1-%016d", i)), val)
			batch.Put([]byte(fmt.Sprintf("b2-%016d", i)), val)
			if rs := batch.Apply(nil); !rs.OK() {
				b.Fatalf("Apply: %v", rs.Error())
			}
		}
	})
}
