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

package server

import (
	"context"
	"encoding/base64"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sysinner/innerstack/v2/pkg/inauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lynkdb/kvgo/v2/pkg/client"
	"github.com/lynkdb/kvgo/v2/pkg/kvapi"
	"github.com/lynkdb/kvgo/v2/pkg/storage"
	_ "github.com/lynkdb/kvgo/v2/pkg/storage/pebble"
)

func Test_LogRangeToken_Malformed(t *testing.T) {
	overflowBytes := append(make([]byte, 0, 11),
		0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01)

	tests := []struct {
		name string

		token string
	}{
		{
			name:  "truncated_single_byte",
			token: "gA==",
		},
		{
			name:  "truncated_after_version",
			token: base64.StdEncoding.EncodeToString([]byte{0x01, 0x80}),
		},
		{
			name:  "overflow_uvarint",
			token: base64.StdEncoding.EncodeToString(overflowBytes),
		},
		{
			name:  "invalid_base64",
			token: "!!!not-base64!!!",
		},
		{
			name:  "unsupported_version",
			token: base64.StdEncoding.EncodeToString([]byte{0x02, 0x01, 0x01}),
		},
		{
			name:  "odd_pair_count",
			token: base64.StdEncoding.EncodeToString([]byte{0x01, 0x05}),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := newLogRangeToken(tc.token); err == nil {
				t.Fatalf("expected error for malformed token %q, got nil", tc.token)
			}
		})
	}
}

func Test_BatchRequest_Valid_NilChecks(t *testing.T) {
	tests := []struct {
		name string

		req *kvapi.BatchRequest
	}{
		{
			name: "nil_batch",
			req:  nil,
		},
		{
			name: "nil_item",
			req: &kvapi.BatchRequest{
				Database: "testdb",
				Items:    []*kvapi.RequestUnion{nil},
			},
		},
		{
			name: "nil_write_oneof",
			req: &kvapi.BatchRequest{
				Database: "testdb",
				Items: []*kvapi.RequestUnion{
					{Value: &kvapi.RequestUnion_Write{Write: nil}},
				},
			},
		},
		{
			name: "nil_delete_oneof",
			req: &kvapi.BatchRequest{
				Database: "testdb",
				Items: []*kvapi.RequestUnion{
					{Value: &kvapi.RequestUnion_Delete{Delete: nil}},
				},
			},
		},
		{
			name: "nil_read_oneof",
			req: &kvapi.BatchRequest{
				Database: "testdb",
				Items: []*kvapi.RequestUnion{
					{Value: &kvapi.RequestUnion_Read{Read: nil}},
				},
			},
		},
		{
			name: "nil_range_oneof",
			req: &kvapi.BatchRequest{
				Database: "testdb",
				Items: []*kvapi.RequestUnion{
					{Value: &kvapi.RequestUnion_Range{Range: nil}},
				},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.req.Valid(); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func Test_GrpcRecoveryInterceptor(t *testing.T) {
	_, err := grpcRecoveryUnaryInterceptor(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/test/Panic"},
		func(ctx context.Context, req any) (any, error) {
			panic("boom")
		},
	)
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected codes.Internal on panic recovery, got %v", err)
	}
}

func Test_Batch_InnerSyncStrip_And_RBAC(t *testing.T) {
	sess, err := test_AdminApi_Open(t, StandaloneMode, "v2_vol_x", "dir=sec-rbac")
	if err != nil {
		t.Fatal(err)
	}
	defer sess.release()

	dbName := "test_sec_rbac"
	adminDB := sess.dbs[0]

	// Create user database.
	wrSpec := kvapi.NewWriteRequest(nsSysDatabaseSpec("aabbcc01"), &kvapi.Database{
		Id:         "aabbcc01",
		Name:       dbName,
		Engine:     storage.DefaultDriver,
		ReplicaNum: 1,
	})
	wrSpec.Database = sysDatabaseName
	if rs, _ := adminDB.api.Write(nil, wrSpec); !rs.OK() {
		t.Fatalf("create db spec failed: %s", rs.ErrorMessage())
	}
	tm := adminDB.dbMapMgr.syncDatabase(&kvapi.Meta{Version: 1}, &kvapi.Database{
		Id:         "aabbcc01",
		Name:       dbName,
		Engine:     storage.DefaultDriver,
		ReplicaNum: 1,
	})
	if err := adminDB._jobDatabaseMapSetup(tm); err != nil {
		t.Fatal(err)
	}

	// Register read-only key and read-write client key.
	roKey := inauth.NewAccessKey()
	roKey.Scopes = []string{AuthScopeDatabase + ":ro"}
	_ = adminDB.keyMgr.Set(roKey)

	rwKey := inauth.NewAccessKey()
	rwKey.Roles = []string{"client"}
	rwKey.Scopes = []string{AuthScopeDatabase}
	_ = adminDB.keyMgr.Set(rwKey)

	roCli, err := (&client.Config{Addr: sess.addr, AccessKey: roKey, Database: dbName}).NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer roCli.Close()

	rwCli, err := (&client.Config{Addr: sess.addr, AccessKey: rwKey, Database: dbName}).NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer rwCli.Close()

	// Read-only key must be denied for Write and Batch Write.
	if rs := roCli.Write(kvapi.NewWriteRequest([]byte("k1"), []byte("v1"))); rs.StatusCode != kvapi.Status_AuthDeny {
		t.Fatalf("expected AuthDeny for ro write, got %d %s", rs.StatusCode, rs.ErrorMessage())
	}
	roBatch := kvapi.NewBatchRequest().SetDatabase(dbName)
	roBatch.Write([]byte("k1"), []byte("v1"))
	if brs := roCli.Batch(roBatch); brs.StatusCode != kvapi.Status_AuthDeny {
		t.Fatalf("expected AuthDeny for ro batch write, got %d %s", brs.StatusCode, brs.ErrorMessage())
	}

	// Client key sending Batch Write with forged Write_Attrs_InnerSync and huge Meta.Updated
	// must have InnerSync stripped and Updated overwritten with server timestamp.
	forgedUpdated := time.Now().UnixMilli() + 3600*1000*24*365
	br := kvapi.NewBatchRequest().SetDatabase(dbName)
	w := br.Write([]byte("k-forged"), []byte("v1"))
	w.Attrs |= kvapi.Write_Attrs_InnerSync
	w.Meta = &kvapi.Meta{Updated: forgedUpdated}

	if brs := rwCli.Batch(br); brs.StatusCode != kvapi.Status_OK {
		t.Fatalf("rw batch write failed: %d %s", brs.StatusCode, brs.ErrorMessage())
	}

	// Read back via read-only key (must succeed) and verify Updated was not forged.
	rs := roCli.Read(kvapi.NewReadRequest([]byte("k-forged")))
	if !rs.OK() || rs.Item() == nil || rs.Item().Meta == nil {
		t.Fatalf("ro read failed: %s", rs.ErrorMessage())
	}
	if rs.Item().Meta.Updated >= forgedUpdated-1000 {
		t.Fatalf("forged Meta.Updated survived Batch InnerSync stripping: got %d", rs.Item().Meta.Updated)
	}

	// Internal API must reject regular client key.
	internalConn, err := (&ConfigTransferSource{
		Addr:      sess.addr,
		Database:  dbName,
		AccessKey: rwKey,
	}).newClient()
	if err != nil {
		t.Fatal(err)
	}
	if lrs := internalConn.innerLogRange(&kvapi.LogRangeRequest{Database: dbName}); lrs.Status == nil || lrs.Status.Code != kvapi.Status_AuthDeny {
		t.Fatalf("expected AuthDeny on internal LogRange for client key, got %v", lrs.Status)
	}
	if irs := internalConn.innerRange(&kvapi.RangeRequest{
		Database: dbName,
		LowerKey: []byte("a"),
		UpperKey: []byte("z"),
		Limit:    10,
	}); irs.StatusCode != kvapi.Status_AuthDeny {
		t.Fatalf("expected AuthDeny on internal Range for client key, got %d %s", irs.StatusCode, irs.ErrorMessage())
	}
}

func Test_SameStore_DualShard_UniqueLogIds(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "shared-store")
	store, err := storage.Open(storage.DefaultDriver, &storage.Options{
		DataDirectory:   dir,
		WriteBufferSize: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		releaseStoreAllocator(store, "shared-db")
		_ = store.Close()
	}()

	cfg := &Config{}
	cfg.Reset()

	rep1, err := NewDatabase(store, "aa112233", "shared-db", 1, 101, cfg, replicaSharedStore(true))
	if err != nil {
		t.Fatal(err)
	}
	defer rep1.Close()

	rep2, err := NewDatabase(store, "aa112233", "shared-db", 2, 102, cfg, replicaSharedStore(true))
	if err != nil {
		t.Fatal(err)
	}
	defer rep2.Close()

	const writesPerReplica = 100
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < writesPerReplica; i++ {
			rs := rep1.Write(kvapi.NewWriteRequest(
				[]byte(fmt.Sprintf("a-%04d", i)),
				[]byte(fmt.Sprintf("v1-%04d", i)),
			))
			if !rs.OK() {
				t.Errorf("rep1 write %d failed: %s", i, rs.ErrorMessage())
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < writesPerReplica; i++ {
			rs := rep2.Write(kvapi.NewWriteRequest(
				[]byte(fmt.Sprintf("m-%04d", i)),
				[]byte(fmt.Sprintf("v2-%04d", i)),
			))
			if !rs.OK() {
				t.Errorf("rep2 write %d failed: %s", i, rs.ErrorMessage())
				return
			}
		}
	}()
	wg.Wait()

	// Verify all 2*writesPerReplica log entries exist with unique IDs.
	iter, err := store.NewIterator(&storage.IterOptions{
		LowerKey: keyLogEncode(0, 0, 0),
		UpperKey: keyLogEncode(1<<61, 0, 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Release()

	seen := map[uint64]bool{}
	for ok := iter.SeekToFirst(); ok; ok = iter.Next() {
		lm, err := kvapi.LogDecode(bytesClone(iter.Value()))
		if err != nil {
			t.Fatalf("log decode failed: %v", err)
		}
		if seen[lm.Id] {
			t.Fatalf("duplicate log id %d", lm.Id)
		}
		seen[lm.Id] = true
	}

	if len(seen) != writesPerReplica*2 {
		t.Fatalf("expected %d unique log entries, got %d", writesPerReplica*2, len(seen))
	}
}

func Test_LogPull_SyncsDeletes(t *testing.T) {
	cfg := &Config{}
	cfg.Reset()

	store1, err := storage.Open(storage.DefaultDriver, &storage.Options{
		DataDirectory: filepath.Join(t.TempDir(), "s1"),
	})
	if err != nil {
		t.Fatal(err)
	}
	store2, err := storage.Open(storage.DefaultDriver, &storage.Options{
		DataDirectory: filepath.Join(t.TempDir(), "s2"),
	})
	if err != nil {
		_ = store1.Close()
		t.Fatal(err)
	}
	defer func() {
		releaseStoreAllocator(store1, "logpull-del")
		releaseStoreAllocator(store2, "logpull-del")
		_ = store1.Close()
		_ = store2.Close()
	}()

	src, err := NewDatabase(store1, "bb112233", "logpull-del", 1, 201, cfg, replicaSharedStore(true))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	dst, err := NewDatabase(store2, "bb112233", "logpull-del", 1, 202, cfg, replicaSharedStore(true))
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()

	tm := &dbMap{
		data: &kvapi.Database{Id: "bb112233", Name: "logpull-del", ReplicaNum: 2},
	}
	shard := &kvapi.DatabaseMap_Shard{
		Id:      1,
		Version: 1,
		Replicas: []*kvapi.DatabaseMap_Replica{
			{Id: 201, StoreId: 1, Action: kReplicaSetup_In},
			{Id: 202, StoreId: 2, Action: kReplicaSetup_In},
		},
	}

	// Write k1 and k2 on src, pull to dst.
	if rs := src.Write(kvapi.NewWriteRequest([]byte("k1"), []byte("v1"))); !rs.OK() {
		t.Fatal(rs.Error())
	}
	if rs := src.Write(kvapi.NewWriteRequest([]byte("k2"), []byte("v2"))); !rs.OK() {
		t.Fatal(rs.Error())
	}
	if err := dst._jobLogPull(tm, shard, nil, []byte{0xff}, src, dst.localStatus.pull(src.replicaId)); err != nil {
		t.Fatal(err)
	}
	if rs := dst.Read(kvapi.NewReadRequest([]byte("k1"))); !rs.OK() {
		t.Fatalf("dst should have k1 after initial pull: %s", rs.ErrorMessage())
	}

	// Delete k1 on src, pull again -> dst MUST delete k1.
	if rs := src.Delete(kvapi.NewDeleteRequest([]byte("k1"))); !rs.OK() {
		t.Fatal(rs.Error())
	}
	if err := dst._jobLogPull(tm, shard, nil, []byte{0xff}, src, dst.localStatus.pull(src.replicaId)); err != nil {
		t.Fatal(err)
	}

	if rs := dst.Read(kvapi.NewReadRequest([]byte("k1"))); !rs.NotFound() {
		t.Fatalf("expected k1 deleted on dst after log pull, got status %d", rs.StatusCode)
	}
	if rs := dst.Read(kvapi.NewReadRequest([]byte("k2"))); !rs.OK() {
		t.Fatalf("expected k2 preserved on dst, got %s", rs.ErrorMessage())
	}
}

func Test_CleanTTL_PreservesNewWriteAndOtherReplicaTTL(t *testing.T) {
	store, err := storage.Open(storage.DefaultDriver, &storage.Options{
		DataDirectory: filepath.Join(t.TempDir(), "ttl-store"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		releaseStoreAllocator(store, "ttl-db")
		_ = store.Close()
	}()

	cfg := &Config{}
	cfg.Reset()

	rep1, err := NewDatabase(store, "cc112233", "ttl-db", 1, 301, cfg, replicaSharedStore(true))
	if err != nil {
		t.Fatal(err)
	}
	defer rep1.Close()

	rep2, err := NewDatabase(store, "cc112233", "ttl-db", 2, 302, cfg, replicaSharedStore(true))
	if err != nil {
		t.Fatal(err)
	}
	defer rep2.Close()

	// Write a short-TTL key on rep2 and an expired+re-written key on rep1.
	if rs := rep2.Write(kvapi.NewWriteRequest([]byte("m-rep2-ttl"), []byte("old")).SetTTL(50)); !rs.OK() {
		t.Fatal(rs.Error())
	}
	if rs := rep1.Write(kvapi.NewWriteRequest([]byte("a-rep1-ttl"), []byte("old")).SetTTL(50)); !rs.OK() {
		t.Fatal(rs.Error())
	}

	time.Sleep(100 * time.Millisecond)

	// Re-write a-rep1-ttl without TTL before rep1 cleans TTL.
	if rs := rep1.Write(kvapi.NewWriteRequest([]byte("a-rep1-ttl"), []byte("fresh"))); !rs.OK() {
		t.Fatal(rs.Error())
	}

	// Run rep1._jobCleanTTL: must preserve a-rep1-ttl ("fresh") AND leave rep2's TTL index intact.
	if err := rep1._jobCleanTTL(); err != nil {
		t.Fatal(err)
	}

	if rs := rep1.Read(kvapi.NewReadRequest([]byte("a-rep1-ttl"))); !rs.OK() || string(rs.Item().Value) != "fresh" {
		t.Fatalf("expected fresh value preserved, got %v", rs)
	}

	// Now run rep2._jobCleanTTL: must clean rep2's expired key cleanly.
	if err := rep2._jobCleanTTL(); err != nil {
		t.Fatal(err)
	}
	if ss := store.Get(keyEncode(nsKeyData, []byte("m-rep2-ttl")), nil); !ss.NotFound() {
		t.Fatalf("expected rep2 expired key physically cleaned, got %v", ss.Error())
	}
}

func Test_TwoPhase_ProposalIdValidation(t *testing.T) {
	store, err := storage.Open(storage.DefaultDriver, &storage.Options{
		DataDirectory: filepath.Join(t.TempDir(), "2pc-store"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		releaseStoreAllocator(store, "2pc-db")
		_ = store.Close()
	}()

	cfg := &Config{}
	cfg.Reset()
	rep, err := NewDatabase(store, "dd112233", "2pc-db", 1, 401, cfg, replicaSharedStore(true))
	if err != nil {
		t.Fatal(err)
	}
	defer rep.Close()

	// Prepare proposal A (id=1001).
	metaA, noop, err := rep._writePrepare(&kvapi.WriteProposalRequest{
		Id:    1001,
		Write: kvapi.NewWriteRequest([]byte("k"), []byte("valA")),
	})
	if err != nil || noop || metaA == nil {
		t.Fatalf("prepare A failed: err=%v noop=%v", err, noop)
	}

	// Simulate proposal A timing out and proposal B (id=1002) replacing it.
	rep.proposalMu.Lock()
	rep.proposals["k"].expired = 0
	rep.proposalMu.Unlock()

	metaB, noop, err := rep._writePrepare(&kvapi.WriteProposalRequest{
		Id:    1002,
		Write: kvapi.NewWriteRequest([]byte("k"), []byte("valB")),
	})
	if err != nil || noop || metaB == nil {
		t.Fatalf("prepare B failed: err=%v noop=%v", err, noop)
	}

	// Delayed Accept from proposal A MUST be rejected.
	if _, err := rep._writeAccept(&kvapi.WriteProposalRequest{
		Id: 1001,
		Write: &kvapi.WriteRequest{
			Key:  []byte("k"),
			Meta: &kvapi.Meta{Version: metaA.Version},
		},
	}); err == nil {
		t.Fatal("expected delayed Accept for stale proposal A to be denied")
	}

	// Proposal B's Accept must succeed and commit valB.
	if _, err := rep._writeAccept(&kvapi.WriteProposalRequest{
		Id: 1002,
		Write: &kvapi.WriteRequest{
			Key:  []byte("k"),
			Meta: &kvapi.Meta{Version: metaB.Version},
		},
	}); err != nil {
		t.Fatalf("accept B failed: %v", err)
	}

	rs := rep.Read(kvapi.NewReadRequest([]byte("k")))
	if !rs.OK() || string(rs.Item().Value) != "valB" {
		t.Fatalf("expected valB committed, got %v", rs)
	}
}

func Test_IncrCache_NamespaceAndSetAdvance(t *testing.T) {
	store, err := storage.Open(storage.DefaultDriver, &storage.Options{
		DataDirectory: filepath.Join(t.TempDir(), "incr-store"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	db, err := newIncrDatabase("ee112233", store)
	if err != nil {
		t.Fatal(err)
	}

	// Same key in different namespaces must get independent IDs.
	ns1, id1, err := db.sync("ns1", 1, 0, []byte("same-key"))
	if err != nil {
		t.Fatal(err)
	}
	ns2, id2, err := db.sync("ns2", 1, 0, []byte("same-key"))
	if err != nil {
		t.Fatal(err)
	}
	if ns1 == ns2 {
		t.Fatalf("expected distinct namespace ids, got %d and %d", ns1, ns2)
	}
	if id1 == 0 || id2 == 0 {
		t.Fatalf("expected non-zero ids, got %d and %d", id1, id2)
	}

	// Calling sync(ns, 0, higherSet, sameKey) must advance Offset past cached value.
	higher := id1 + 50
	if _, got, err := db.sync("ns1", 0, higher, []byte("same-key")); err != nil {
		t.Fatal(err)
	} else if got < higher {
		t.Fatalf("expected offset advanced to >= %d, got %d", higher, got)
	}

	// Next new key in ns1 must get > higher.
	if _, nextId, err := db.sync("ns1", 1, 0, []byte("other-key")); err != nil {
		t.Fatal(err)
	} else if nextId <= higher {
		t.Fatalf("expected next id > %d, got %d", higher, nextId)
	}
}

func Test_Shutdown_UnderConcurrentRequests_NoPanic(t *testing.T) {
	sess, err := test_AdminApi_Open(t, StandaloneMode, "v2_vol_x", "dir=shutdown-stress")
	if err != nil {
		t.Fatal(err)
	}

	dbName := "test_shutdown_db"
	srv := sess.dbs[0]

	wrSpec := kvapi.NewWriteRequest(nsSysDatabaseSpec("ff112233"), &kvapi.Database{
		Id:         "ff112233",
		Name:       dbName,
		Engine:     storage.DefaultDriver,
		ReplicaNum: 1,
	})
	wrSpec.Database = sysDatabaseName
	if rs, _ := srv.api.Write(nil, wrSpec); !rs.OK() {
		t.Fatal(rs.Error())
	}
	tm := srv.dbMapMgr.syncDatabase(&kvapi.Meta{Version: 1}, &kvapi.Database{
		Id:         "ff112233",
		Name:       dbName,
		Engine:     storage.DefaultDriver,
		ReplicaNum: 1,
	})
	if err := srv._jobDatabaseMapSetup(tm); err != nil {
		t.Fatal(err)
	}

	cli, err := (&client.Config{
		Addr:      sess.addr,
		AccessKey: srv.cfg.Server.AccessKey,
		Database:  dbName,
	}).NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	var stop atomic.Bool
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; !stop.Load() && i < 200; i++ {
				key := []byte(fmt.Sprintf("k-%d-%d", worker, i))
				_ = cli.Write(kvapi.NewWriteRequest(key, []byte("val")))
				_ = cli.Read(kvapi.NewReadRequest(key))
			}
		}(w)
	}

	time.Sleep(50 * time.Millisecond)
	sess.release()
	stop.Store(true)
	wg.Wait()
}
