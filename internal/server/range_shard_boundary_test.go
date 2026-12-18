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
	"fmt"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/lynkdb/kvgo/v2/pkg/kvapi"
	"github.com/lynkdb/kvgo/v2/pkg/storage"
	_ "github.com/lynkdb/kvgo/v2/pkg/storage/pebble"
)

func newTwoShardRangeTestAPI(
	t *testing.T,
	dbId string,
	dbName string,
	sameStore bool,
) (*serviceApiImpl, storage.Conn, storage.Conn) {
	t.Helper()

	cfg := &Config{}
	cfg.Reset()

	store1, err := storage.Open(storage.DefaultDriver, &storage.Options{
		DataDirectory:   filepath.Join(t.TempDir(), "store1"),
		WriteBufferSize: 16,
	})
	if err != nil {
		t.Fatalf("open store1 failed: %v", err)
	}

	store2 := store1
	shard2StoreId := uint64(1)
	if !sameStore {
		store2, err = storage.Open(storage.DefaultDriver, &storage.Options{
			DataDirectory:   filepath.Join(t.TempDir(), "store2"),
			WriteBufferSize: 16,
		})
		if err != nil {
			_ = store1.Close()
			t.Fatalf("open store2 failed: %v", err)
		}
		shard2StoreId = 2
	}

	t.Cleanup(func() {
		dbReplicaMut.Lock()
		delete(dbReplicaSet, fmt.Sprintf("%s.%d", dbId, 1))
		delete(dbReplicaSet, fmt.Sprintf("%s.%d", dbId, 2))
		dbReplicaMut.Unlock()

		_ = store1.Close()
		if !sameStore {
			_ = store2.Close()
		}
	})

	storeMgr := newStoreManager()
	dbMapMgr := newDatabaseMapMgr(cfg, storeMgr)

	tm := &dbMap{
		cfg: cfg,
		meta: &kvapi.Meta{
			Version: 1,
		},
		data: &kvapi.Database{
			Id:         dbId,
			Name:       dbName,
			Engine:     storage.DefaultDriver,
			ReplicaNum: 1,
		},
		mapMeta: &kvapi.Meta{
			Version: 1,
		},
		mapData: &kvapi.DatabaseMap{
			Id:      dbId,
			Version: 1,
			Shards: []*kvapi.DatabaseMap_Shard{
				{
					Id:       1,
					Version:  1,
					LowerKey: nil,
					Action:   kShardSetup_In,
					Replicas: []*kvapi.DatabaseMap_Replica{
						{
							Id:      1,
							StoreId: 1,
							Action:  kReplicaSetup_In,
						},
					},
				},
				{
					Id:       2,
					Version:  1,
					LowerKey: []byte("m"),
					Action:   kShardSetup_In,
					Replicas: []*kvapi.DatabaseMap_Replica{
						{
							Id:      2,
							StoreId: shard2StoreId,
							Action:  kReplicaSetup_In,
						},
					},
				},
			},
		},
		storeMgr:   storeMgr,
		replicas:   map[uint64]*dbReplica{},
		rmReplicas: map[uint64]int64{},
	}

	tm.syncStore(1, store1)
	if !sameStore {
		tm.syncStore(2, store2)
	}

	dbMapMgr.mu.Lock()
	dbMapMgr.databases[dbId] = tm
	dbMapMgr.arrDatabases = append(dbMapMgr.arrDatabases, tm)
	dbMapMgr.indexes[dbName] = dbId
	dbMapMgr.mu.Unlock()

	srv := &dbServer{
		cfg:      *cfg,
		storeMgr: storeMgr,
		dbMapMgr: dbMapMgr,
	}
	api := &serviceApiImpl{
		dbServer: srv,
	}

	keys := []string{"a", "b", "l", "m", "m0", "n", "z"}
	for _, k := range keys {
		req := kvapi.NewWriteRequest([]byte(k), []byte("val-"+k))
		req.Database = dbName
		rs, err := api.Write(nil, req)
		if err != nil {
			t.Fatalf("write key %q failed: %v", k, err)
		}
		if rs == nil || !rs.OK() {
			t.Fatalf("write key %q status error: %v", k, rs)
		}
	}

	for _, k := range keys {
		req := kvapi.NewReadRequest([]byte(k))
		req.Database = dbName
		rs, err := api.Read(nil, req)
		if err != nil {
			t.Fatalf("read key %q failed: %v", k, err)
		}
		if rs == nil || !rs.OK() {
			t.Fatalf("read key %q status error: %v", k, rs)
		}
	}

	if !sameStore {
		if ss := store1.Get(keyEncode(nsKeyData, []byte("m")), nil); !ss.NotFound() {
			t.Fatalf("expected boundary key %q absent on store1, got %v", "m", ss.Error())
		}
		if ss := store2.Get(keyEncode(nsKeyData, []byte("m")), nil); !ss.OK() {
			t.Fatalf("expected boundary key %q present on store2, got %v", "m", ss.Error())
		}
	}

	return api, store1, store2
}

func Test_CrossShardRange_Boundary(t *testing.T) {
	tests := []struct {
		name string

		dbId string

		dbName string

		sameStore bool

		lowerKey string

		upperKey string

		revert bool

		limit int64

		wantKeys []string
	}{
		{
			name:      "diff_store_forward_cross_boundary",
			dbId:      "0000a501",
			dbName:    "test_m5_diff_fwd",
			sameStore: false,
			lowerKey:  "a",
			upperKey:  "z",
			revert:    false,
			limit:     100,
			wantKeys:  []string{"b", "l", "m", "m0", "n", "z"},
		},
		{
			name:      "diff_store_forward_from_boundary",
			dbId:      "0000a502",
			dbName:    "test_m5_diff_from_m",
			sameStore: false,
			lowerKey:  "m",
			upperKey:  "z",
			revert:    false,
			limit:     100,
			wantKeys:  []string{"m0", "n", "z"},
		},
		{
			name:      "diff_store_reverse_cross_boundary",
			dbId:      "0000a503",
			dbName:    "test_m5_diff_rev",
			sameStore: false,
			lowerKey:  "a",
			upperKey:  "z",
			revert:    true,
			limit:     100,
			wantKeys:  []string{"n", "m0", "m", "l", "b", "a"},
		},
		{
			name:      "same_store_forward_cross_boundary",
			dbId:      "0000a504",
			dbName:    "test_m5_same_fwd",
			sameStore: true,
			lowerKey:  "a",
			upperKey:  "z",
			revert:    false,
			limit:     100,
			wantKeys:  []string{"b", "l", "m", "m0", "n", "z"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			api, _, _ := newTwoShardRangeTestAPI(t, tc.dbId, tc.dbName, tc.sameStore)

			req := &kvapi.RangeRequest{
				Database: tc.dbName,
				LowerKey: []byte(tc.lowerKey),
				UpperKey: []byte(tc.upperKey),
				Revert:   tc.revert,
				Limit:    tc.limit,
			}
			rs, err := api.Range(nil, req)
			if err != nil {
				t.Fatalf("range failed: %v", err)
			}
			if rs == nil || !rs.OK() {
				t.Fatalf("range status error: %v", rs)
			}

			gotKeys := make([]string, 0, len(rs.Items))
			for _, item := range rs.Items {
				gotKeys = append(gotKeys, string(item.Key))
			}

			t.Logf("got keys: %v, want keys: %v", gotKeys, tc.wantKeys)
			if !reflect.DeepEqual(gotKeys, tc.wantKeys) {
				t.Errorf("got keys %v, want %v", gotKeys, tc.wantKeys)
			}
		})
	}
}
