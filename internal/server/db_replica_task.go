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
	"bytes"
	"errors"
	"time"

	"github.com/hooto/hlog4g/hlog"
	"github.com/lynkdb/kvgo/v2/pkg/kvapi"
	"github.com/lynkdb/kvgo/v2/pkg/storage"
)

func (it *dbReplica) _task_deleteRange(ds *dbServer,
	shard *kvapi.DatabaseMap_Shard, lowerKey, upperKey []byte,
) error {
	if it.isClosed() || it.store == nil {
		return errors.New("logic deny")
	}

	type nsItem struct {
		name  string
		lower []byte
		upper []byte
	}

	for _, item := range []nsItem{
		{
			"meta",
			keyEncode(nsKeyMeta, lowerKey),
			keyEncode(nsKeyMeta, upperKey),
		},
		{
			"data",
			keyEncode(nsKeyData, lowerKey),
			keyEncode(nsKeyData, upperKey),
		},
	} {
		rs := it.store.DeleteRange(item.lower, item.upper, nil)
		testPrintf("shard %d replica %d, ns %s, remove key-range %v ~ %v, result %v",
			it.shardId, it.replicaId, item.name, item.lower, item.upper, rs.OK())

		if !rs.OK() {
			return rs.Error()
		}

		if err := it.store.ExpCompact(item.lower, item.upper); err == nil {
			testPrintf("shard %d replica %d, ns %s, remove key-range %v ~ %v, compact ok",
				it.shardId, it.replicaId, item.name, item.lower, item.upper)
		}
	}

	ds.auditLogger.Put("range-delete", "database %s:%s, shard %d, rep %d, key-range deleted",
		it.dbName, it.dbId, shard.Id, it.replicaId)

	it.localStatus.storageUsed.mapVersion = 0

	return nil
}

func (it *dbReplica) taskStatusRefresh(
	tm *dbMap,
	shard *kvapi.DatabaseMap_Shard, lowerKey, upperKey []byte, forceRefresh bool,
) error {
	if it.isClosed() || it.store == nil {
		return nil
	}

	// testPrintf("shard %d, replica status refresh %d", it.shardId, it.replicaId)

	forceRefresh = false

	var (
		tn = timesec()
	)

	refreshStorageUsed := func() error {

		it.localStatus.mu.Lock()
		prevUpdated := it.localStatus.storageUsed.updated
		prevMapVersion := it.localStatus.storageUsed.mapVersion
		prevValue := it.localStatus.storageUsed.value
		prevCountUpdated := it.localStatus.storageUsed.countUpdated
		it.localStatus.mu.Unlock()

		if (kvapi.AttrAllow(shard.Action, kShardSetup_SplitIn) ||
			kvapi.AttrAllow(shard.Action, kShardSetup_SplitOut) ||
			kvapi.AttrAllow(shard.Action, kShardSetup_Rebalance)) && absInt64(tn-prevUpdated) > 60 {
			//
		} else if !forceRefresh &&
			prevMapVersion == shard.Version &&
			prevUpdated+dbReplicaStatusRefresh_IntervalSecond > tn &&
			it.localStatus.kvWriteSize.Load() < kShardSplit_CapacitySize_Fresh {
			return nil
		}

		var (
			lowerKey = bytesClone(lowerKey)
			upperKey = append(bytesClone(upperKey), 0xff)
		)

		rs, err := it.store.SizeOf([]*storage.IterOptions{
			{
				LowerKey: keyEncode(nsKeyData, lowerKey),
				UpperKey: keyEncode(nsKeyData, upperKey),
			},
		})
		if err != nil {
			testPrintf("size of %v", err)
			return err
		}

		ir := float64(0)
		if prevValue > 0 {
			ir = float64(absInt64((rs[0]/(1<<20))-prevValue)) / float64(prevValue)
		}

		var (
			newCount    int64
			hasNewCount bool
			newKeyStats []*kvapi.DatabaseMapStatus_KeyStat
			updateStats = ir > 0.05 || prevCountUpdated+dbReplicaStatusRefresh_KeyStatIntervalSecond < tn
		)

		if updateStats {
			t0 := time.Now()
			_, dbData := tm.snapshotDatabase()

			if krs, err := it.store.KeyStats(&storage.IterOptions{
				LowerKey: keyEncode(nsKeyMeta, lowerKey),
				UpperKey: keyEncode(nsKeyMeta, upperKey),
			}); err == nil {
				newCount = krs.Keys
				hasNewCount = true
			}

			newKeyStats = []*kvapi.DatabaseMapStatus_KeyStat{}
			if dbData != nil {
				for _, ks := range dbData.KeyStats {
					if len(ks.Key) == 0 {
						continue
					}
					if bytes.Compare(ks.Key, lowerKey) < 0 ||
						bytes.Compare(ks.Key, upperKey) > 0 {
						continue
					}

					smb, err := it.store.SizeOf([]*storage.IterOptions{
						{
							LowerKey: keyEncode(nsKeyData, ks.Key),
							UpperKey: keyEncode(nsKeyData, append(bytesClone(ks.Key), 0xff)),
						},
					})
					if err != nil {
						continue
					}

					if krs, err := it.store.KeyStats(&storage.IterOptions{
						LowerKey: keyEncode(nsKeyMeta, ks.Key),
						UpperKey: keyEncode(nsKeyMeta, append(bytesClone(ks.Key), 0xff)),
					}); err == nil {
						newKeyStats = append(
							newKeyStats,
							&kvapi.DatabaseMapStatus_KeyStat{
								Key:    ks.Key,
								Num:    krs.Keys,
								SizeMb: smb[0] / (1 << 20),
							},
						)
					}
				}
				hlog.Printf(
					"info",
					"db %s, replica key-stats refresh rep %d:%d, chg-rate %.2f, time in %v",
					dbData.Name,
					shard.Id,
					it.replicaId,
					ir,
					time.Since(t0),
				)
			}
		}

		it.localStatus.mu.Lock()
		it.localStatus.storageUsed.mapVersion = shard.Version
		it.localStatus.storageUsed.updated = tn
		if updateStats {
			it.localStatus.storageUsed.value = rs[0] / (1 << 20)
			it.localStatus.storageUsed.countUpdated = tn
			if hasNewCount {
				it.localStatus.storageUsed.count = newCount
			}
			it.localStatus.storageUsed.keyStats = newKeyStats
		}
		it.localStatus.mu.Unlock()

		it.localStatus.kvWriteKeys.Store(0)
		it.localStatus.kvWriteSize.Store(0)

		return nil
	}

	if err := refreshStorageUsed(); err != nil {
		return err
	}

	return nil
}
