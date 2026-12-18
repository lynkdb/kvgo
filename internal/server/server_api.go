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
	"fmt"
	mrand "math/rand"
	"time"

	"github.com/hooto/hlog4g/hlog"

	"github.com/lynkdb/kvgo/v2/pkg/kvapi"
	"github.com/lynkdb/kvgo/v2/pkg/storage"
)

type pQueItem struct {
	logVersion uint64
	incrNs     uint32
	incrId     uint64
	noopMeta   *kvapi.Meta
	clientErr  string
	existed    bool
}

func cloneWriteRequest(src *kvapi.WriteRequest) *kvapi.WriteRequest {
	cp := &kvapi.WriteRequest{
		Database:      src.Database,
		Key:           bytesClone(src.Key),
		Value:         bytesClone(src.Value),
		Attrs:         src.Attrs,
		PrevVersion:   src.PrevVersion,
		PrevChecksum:  src.PrevChecksum,
		PrevAttrs:     src.PrevAttrs,
		PrevIncrId:    src.PrevIncrId,
		CreateOnly:    src.CreateOnly,
		IncrNamespace: src.IncrNamespace,
	}
	if src.Meta != nil {
		cp.Meta = &kvapi.Meta{
			Version:  src.Meta.Version,
			IncrNs:   src.Meta.IncrNs,
			IncrId:   src.Meta.IncrId,
			Updated:  src.Meta.Updated,
			Expired:  src.Meta.Expired,
			Attrs:    src.Meta.Attrs,
			Size:     src.Meta.Size,
			Checksum: src.Meta.Checksum,
			Extra:    bytesClone(src.Meta.Extra),
		}
	} else {
		cp.Meta = &kvapi.Meta{}
	}
	return cp
}

func (it *dbServer) apiWrite(
	req *kvapi.WriteRequest,
	selectShard *dbMapSelectShard,
) *kvapi.ResultSet {

	if selectShard == nil {
		return newResultSetWithServerError("server not ready : shard init")
	}

	if selectShard.replicaNum < minReplicaCap ||
		selectShard.replicaNum > maxReplicaCap ||
		len(selectShard.replicas)*2 < selectShard.replicaNum {

		return newResultSetWithServerError(fmt.Sprintf("server not ready : replicas %d/%d",
			len(selectShard.replicas), selectShard.replicaNum))
	}

	if err := req.Valid(); err != nil {
		return newResultSetWithClientError(err.Error())
	}

	var (
		t0 = timeNow()
	)

	if it.cfg.Server.MetricsEnable {
		defer func() {
			metricCounter.Add(metricService, "Key.Write", 1)
			metricLatency.Add(metricService, "Key.Write", time.Since(t0).Seconds())
			metricCounter.Add(metricServiceSize, "Key.Write", float64(len(req.Key)+len(req.Value)))
		}()
	}

	if len(selectShard.replicas) < selectShard.replicaNum {
		testPrintf("write to replicas %d/%d", len(selectShard.replicas), selectShard.replicaNum)
	}

	if req.Meta == nil {
		req.Meta = &kvapi.Meta{}
	}

	if req.Meta.Updated <= 0 || !kvapi.AttrAllow(req.Attrs, kvapi.Write_Attrs_InnerSync) {
		req.Meta.Updated = t0.UnixMilli()
	}

	var (
		nCap       = selectShard.replicaNum
		nReps      = len(selectShard.replicas)
		pNum       = 0
		noopNum    = 0
		doneNum    = 0
		pLog       = uint64(0)
		pIncNs     = uint32(0)
		pInc       = uint64(0)
		noopMeta   *kvapi.Meta
		clientErr  string
		pQue       = make(chan pQueItem, nReps+1)
		pTTL       = time.Millisecond * time.Duration(writeProposalTTL)
		proposalId = randUint64()
	)

	for _, trep := range selectShard.replicas {
		repReq := &kvapi.WriteProposalRequest{
			Id:    proposalId,
			Write: cloneWriteRequest(req),
		}

		go func(trep *dbReplica, prepReq *kvapi.WriteProposalRequest) {

			pMeta, noop, err := trep._writePrepare(prepReq)

			if err != nil {
				var ce *prepareClientError
				if errors.As(err, &ce) {
					pQue <- pQueItem{clientErr: ce.msg}
				} else {
					pQue <- pQueItem{}
				}
				return
			}

			if noop && pMeta != nil {
				pQue <- pQueItem{noopMeta: pMeta}
				return
			}

			if pMeta != nil && pMeta.Version > 0 {
				pQue <- pQueItem{
					logVersion: pMeta.Version,
					incrNs:     pMeta.IncrNs,
					incrId:     pMeta.IncrId,
				}
			} else {
				pQue <- pQueItem{}
			}
		}(trep, repReq)
	}

	for {

		select {
		case v := <-pQue:
			doneNum += 1
			if v.clientErr != "" {
				if clientErr == "" {
					clientErr = v.clientErr
				}
			} else if v.noopMeta != nil {
				noopNum += 1
				if noopMeta == nil || v.noopMeta.Version > noopMeta.Version {
					noopMeta = v.noopMeta
				}
			} else if v.logVersion > 0 {
				pNum += 1
				if v.logVersion > pLog {
					pLog = v.logVersion
				}
				if v.incrId > pInc {
					pInc = v.incrId
					pIncNs = v.incrNs
				} else if v.incrId == pInc && v.incrNs > 0 && pIncNs == 0 {
					pIncNs = v.incrNs
				}
			}

		case <-time.After(pTTL):
			pTTL = -1
		}

		if doneNum >= nReps || pTTL == -1 {
			break
		}
		if ((pNum*2) > nCap || (noopNum*2) > nCap) && pTTL > 0 {
			pTTL = time.Millisecond * 10
		}
	}

	if (noopNum*2) > nCap && noopMeta != nil {
		rs := newResultSetOK()
		resultSetAppend(rs, req.Key, &kvapi.Meta{
			Version: noopMeta.Version,
			IncrNs:  noopMeta.IncrNs,
			IncrId:  noopMeta.IncrId,
			Updated: noopMeta.Updated,
		}, nil)
		return rs
	}

	if (pNum * 2) <= nCap {
		if clientErr != "" {
			return newResultSetWithClientError(clientErr)
		}
		return newResultSetWithServerError(fmt.Sprintf("p1 fail %d/%d", pNum, nCap))
	}

	pNum = 0
	doneNum = 0
	pTTL = time.Millisecond * time.Duration(writeProposalTTL)
	pQue2 := make(chan uint64, nReps+1)

	for _, trep := range selectShard.replicas {
		repAccept := &kvapi.WriteProposalRequest{
			Id: proposalId,
			Write: &kvapi.WriteRequest{
				Key:   bytesClone(req.Key),
				Attrs: req.Attrs,
				Meta: &kvapi.Meta{
					Version: pLog,
					IncrNs:  pIncNs,
					IncrId:  pInc,
				},
			},
		}
		go func(trep *dbReplica, accReq *kvapi.WriteProposalRequest) {

			aMeta, err := trep._writeAccept(accReq)

			if err == nil && aMeta != nil && aMeta.Version == pLog {
				pQue2 <- 1
			} else {
				pQue2 <- 0
			}

		}(trep, repAccept)
	}

	for {

		select {
		case v := <-pQue2:
			doneNum += 1
			if v == 1 {
				pNum += 1
			}

		case <-time.After(pTTL):
			pTTL = -1
		}

		if doneNum >= nReps || pTTL == -1 {
			break
		}
		if (pNum*2) > nCap && pTTL > 0 {
			pTTL = time.Millisecond * 10
		}
	}

	if (pNum * 2) <= nCap {
		return newResultSetWithServerError(fmt.Sprintf("p2 fail %d/%d", pNum, nCap))
	}

	rs := newResultSetOK()
	resultSetAppend(rs, req.Key, &kvapi.Meta{
		Version: pLog,
		IncrNs:  pIncNs,
		IncrId:  pInc,
		Updated: req.Meta.Updated,
	}, nil)

	return rs
}

func (it *dbServer) apiDelete(
	req *kvapi.DeleteRequest,
	selectShard *dbMapSelectShard,
) *kvapi.ResultSet {

	if selectShard == nil {
		return newResultSetWithServerError("server not ready : shard init")
	}

	if selectShard.replicaNum < minReplicaCap ||
		selectShard.replicaNum > maxReplicaCap ||
		len(selectShard.replicas)*2 < selectShard.replicaNum {

		return newResultSetWithServerError(fmt.Sprintf("server not ready : replicas %d/%d",
			len(selectShard.replicas), selectShard.replicaNum))
	}

	if err := req.Valid(); err != nil {
		return newResultSetWithClientError(err.Error())
	}

	var (
		t0 = timeNow()
	)

	if it.cfg.Server.MetricsEnable {
		defer func() {
			metricCounter.Add(metricService, "Key.Delete", 1)
			metricLatency.Add(metricService, "Key.Delete", time.Since(t0).Seconds())
			metricCounter.Add(metricServiceSize, "Key.Delete", float64(len(req.Key)))
		}()
	}

	var (
		nCap       = selectShard.replicaNum
		nReps      = len(selectShard.replicas)
		pNum       = 0
		existedNum = 0
		doneNum    = 0
		pLog       = uint64(0)
		clientErr  string
		pQue       = make(chan pQueItem, nReps+1)
		pTTL       = time.Millisecond * time.Duration(writeProposalTTL)
		proposalId = randUint64()
	)

	for _, trep := range selectShard.replicas {
		repPrepare := &kvapi.DeleteProposalRequest{
			Id:    proposalId,
			Key:   bytesClone(req.Key),
			Meta:  &kvapi.Meta{},
			Attrs: req.Attrs,
		}

		go func(trep *dbReplica, prepReq *kvapi.DeleteProposalRequest) {

			pMeta, existed, err := trep._deletePrepare(
				prepReq,
				req.PrevVersion,
				req.PrevChecksum,
				req.PrevAttrs,
			)

			if err != nil {
				var ce *prepareClientError
				if errors.As(err, &ce) {
					pQue <- pQueItem{clientErr: ce.msg}
				} else {
					pQue <- pQueItem{}
				}
				return
			}

			if pMeta != nil && pMeta.Version > 0 {
				pQue <- pQueItem{
					logVersion: pMeta.Version,
					existed:    existed,
				}
			} else {
				pQue <- pQueItem{}
			}
		}(trep, repPrepare)
	}

	for {

		select {
		case v := <-pQue:
			doneNum += 1
			if v.clientErr != "" {
				if clientErr == "" {
					clientErr = v.clientErr
				}
			} else if v.logVersion > 0 {
				pNum += 1
				if v.existed {
					existedNum += 1
				}
				if v.logVersion > pLog {
					pLog = v.logVersion
				}
			}

		case <-time.After(pTTL):
			pTTL = -1
		}

		if doneNum >= nReps || pTTL == -1 {
			break
		}
		if (pNum*2) > nCap && pTTL > 0 {
			pTTL = time.Millisecond * 10
		}
	}

	if (pNum * 2) <= nCap {
		if clientErr != "" {
			return newResultSetWithClientError(clientErr)
		}
		return newResultSetWithServerError(fmt.Sprintf("p1 fail %d/%d", pNum, nCap))
	}

	if existedNum == 0 {
		return newResultSetOK()
	}

	pNum = 0
	doneNum = 0
	pTTL = time.Millisecond * time.Duration(writeProposalTTL)
	pQue2 := make(chan uint64, nReps+1)

	for _, trep := range selectShard.replicas {
		repAccept := &kvapi.DeleteProposalRequest{
			Id:  proposalId,
			Key: bytesClone(req.Key),
			Meta: &kvapi.Meta{
				Version: pLog,
			},
			Attrs: req.Attrs,
		}
		go func(trep *dbReplica, accReq *kvapi.DeleteProposalRequest) {

			aMeta, err := trep._deleteAccept(accReq)

			if err == nil && aMeta != nil && aMeta.Version == pLog {
				pQue2 <- 1
			} else {
				pQue2 <- 0
			}

		}(trep, repAccept)
	}

	for {

		select {
		case v := <-pQue2:
			doneNum += 1
			if v == 1 {
				pNum += 1
			}

		case <-time.After(pTTL):
			pTTL = -1
		}

		if doneNum >= nReps || pTTL == -1 {
			break
		}
		if (pNum*2) > nCap && pTTL > 0 {
			pTTL = time.Millisecond * 10
		}
	}

	if (pNum * 2) <= nCap {
		return newResultSetWithServerError(fmt.Sprintf("p2 fail %d/%d", pNum, nCap))
	}

	rs := newResultSetOK()
	resultSetAppend(rs, req.Key, &kvapi.Meta{
		Version: pLog,
	}, nil)

	return rs
}

func (it *dbServer) apiReadShard(
	req *kvapi.ReadRequest,
	selectShard *dbMapSelectShard,
) *kvapi.ResultSet {
	if selectShard == nil {
		return newResultSetWithServerError("server not ready : shard init")
	}

	if selectShard.replicaNum < minReplicaCap ||
		selectShard.replicaNum > maxReplicaCap ||
		len(selectShard.replicas)*2 < selectShard.replicaNum {

		return newResultSetWithServerError(fmt.Sprintf("server not ready : replicas %d/%d",
			len(selectShard.replicas), selectShard.replicaNum))
	}

	reps := append([]*dbReplica(nil), selectShard.replicas...)
	if len(reps) > 1 {
		if i := mrand.Intn(len(reps)); i > 0 {
			reps = append(reps[i:], reps[:i]...)
		}
	}

	var (
		notFoundRs *kvapi.ResultSet
		errRs      *kvapi.ResultSet
	)

	for _, rep := range reps {

		rs := rep.Read(&kvapi.ReadRequest{
			Keys:  selectShard.keys,
			Attrs: req.Attrs,
		})

		if rs.OK() {
			return rs
		}
		if rs.NotFound() {
			if notFoundRs == nil {
				notFoundRs = rs
			}
		} else if errRs == nil {
			errRs = rs
		}
	}

	if errRs != nil {
		return errRs
	}
	if notFoundRs != nil {
		return notFoundRs
	}

	return newResultSetWithServerError("server not ready")
}

func (it *dbServer) apiRead(
	req *kvapi.ReadRequest,
	selectShards []*dbMapSelectShard,
) *kvapi.ResultSet {

	if len(selectShards) == 0 {
		return newResultSetWithServerError("server not ready : shard init")
	}

	var (
		t0 = timeNow()
		sz int
	)

	if it.cfg.Server.MetricsEnable {
		defer func() {
			metricCounter.Add(metricService, "Key.Read", 1)
			metricLatency.Add(metricService, "Key.Read", time.Since(t0).Seconds())
			metricCounter.Add(metricServiceSize, "Key.Read", float64(sz))
		}()
	}

	var (
		indexes = map[string][]int{}
		rs      = &kvapi.ResultSet{
			Items: make([]*kvapi.KeyValue, len(req.Keys)),
		}
		hit = 0
	)

	for i, key := range req.Keys {
		if _, ok := indexes[string(key)]; ok {
			indexes[string(key)] = append(indexes[string(key)], i)
		} else {
			indexes[string(key)] = []int{i}
		}
	}

	for _, selectShard := range selectShards {
		rs2 := it.apiReadShard(req, selectShard)
		if !rs2.OK() && !rs2.NotFound() {
			return rs2
		}
		for _, item := range rs2.Items {
			if idx, ok := indexes[string(item.Key)]; ok && len(idx) > 0 {
				rs.Items[idx[0]] = item
				indexes[string(item.Key)] = idx[1:]
				hit += 1
				sz += len(item.Key) + len(item.Value)
			}
		}
		if rs2.MaxVersion > rs.MaxVersion {
			rs.MaxVersion = rs2.MaxVersion
		}
	}

	if hit == len(req.Keys) {
		rs.StatusCode = kvapi.Status_OK
	} else {
		rs.StatusCode = kvapi.Status_NotFound
	}

	return rs
}

func (it *dbServer) apiRange(
	req *kvapi.RangeRequest,
	selectShards []*dbMapSelectShard,
) *kvapi.ResultSet {

	if len(selectShards) == 0 {
		return newResultSetWithServerError("server not ready : shard init")
	}

	var (
		t0 = timeNow()
		sz int
	)

	if it.cfg.Server.MetricsEnable {
		defer func() {
			metricCounter.Add(metricService, "Key.Range", 1)
			metricLatency.Add(metricService, "Key.Range", time.Since(t0).Seconds())
			metricCounter.Add(metricServiceSize, "Key.Range", float64(sz))
		}()
	}

	var (
		rs    = &kvapi.ResultSet{}
		limit = req.Limit
	)
	if limit > kvapi.Service_Range_MaxLimit {
		limit = kvapi.Service_Range_MaxLimit
	} else if limit < 1 {
		limit = 1
	}

	for idx, selectShard := range selectShards {
		if len(selectShard.replicas) == 0 {
			return newResultSetWithServerError("shard in pending")
		}

		var (
			lower          = bytesClone(selectShard.lowerKey)
			upper          = bytesClone(selectShard.upperKey)
			lowerInclusive bool
			upperExclusive bool
		)

		if req.Revert {
			lowerInclusive = true
			upperExclusive = true
			if bytes.Compare(lower, req.LowerKey) < 0 {
				lower = bytesClone(req.LowerKey)
			}
			if len(upper) == 0 || bytes.Compare(upper, req.UpperKey) > 0 {
				upper = bytesClone(req.UpperKey)
			}
		} else {
			if bytes.Compare(lower, req.LowerKey) <= 0 {
				lower = bytesClone(req.LowerKey)
				lowerInclusive = false
			} else {
				lowerInclusive = true
			}

			if len(upper) == 0 || bytes.Compare(req.UpperKey, upper) < 0 {
				upper = bytesClone(req.UpperKey)
				upperExclusive = false
			} else {
				upperExclusive = true
			}
		}

		subReq := &kvapi.RangeRequest{
			LowerKey: lower,
			UpperKey: upper,
			Attrs:    req.Attrs,
			Revert:   req.Revert,
			Limit:    limit,
		}

		var rs2 *kvapi.ResultSet
		for _, rep := range selectShard.replicas {
			rs2 = rep.rangeWithBounds(subReq, lowerInclusive, upperExclusive)
			if rs2.OK() || rs2.NotFound() {
				break
			}
		}
		if rs2 == nil {
			return newResultSetWithServerError("shard in pending")
		}
		if !rs2.OK() && !rs2.NotFound() {
			return rs2
		}
		if rs2.MaxVersion > rs.MaxVersion {
			rs.MaxVersion = rs2.MaxVersion
		}
		if rs2.NextResultSet {
			rs.NextResultSet = true
		}
		if len(rs2.Items) > 0 {
			for _, item := range rs2.Items {
				sz += len(item.Key) + len(item.Value)
			}
			rs.Items = append(rs.Items, rs2.Items...)
			limit -= int64(len(rs2.Items))
			if limit <= 0 {
				if idx+1 < len(selectShards) {
					rs.NextResultSet = true
				}
				break
			}
		}
	}

	if len(rs.Items) == 0 {
		rs.StatusCode = kvapi.Status_NotFound
	} else {
		rs.StatusCode = kvapi.Status_OK
	}

	return rs
}

type innerLogRangeFilter struct {
	index int
	size  int
	meta  *kvapi.LogMeta
}

func (it *dbServer) apiInnerLogRange(req *kvapi.LogRangeRequest,
	dm *dbMap, token *logRangeToken) *kvapi.LogRangeResponse {

	var (
		t0        = timeNow()
		sz        int
		limitNum  = 10000
		limitSize = 2 << 20
		readSize  int
		rs        = &kvapi.LogRangeResponse{
			ServerId:   it.cfg.Server.ID,
			DatabaseId: dm.data.Id,
		}
		keyLogMap = map[string]*innerLogRangeFilter{}
	)

	if it.cfg.Server.MetricsEnable {
		defer func() {
			metricCounter.Add(metricService, "Log.Range", 1)
			metricLatency.Add(metricService, "Log.Range", time.Since(t0).Seconds())
			metricCounter.Add(metricServiceSize, "Log.Range", float64(sz))
			metricCounter.Add(metricService, "Log.RangeN", float64(len(rs.Items)))
		}()
	}

	storeIter := func(store storage.Conn, tokenItem *logRangeTokenItem, rs *kvapi.LogRangeResponse) error {

		var (
			lowerKey = keyLogEncode(tokenItem.offset+1, 0, 0)
			upperKey = keyLogEncode(1<<63, 0, 0)
			hitNum   = 0
		)

		iter, err := store.NewIterator(&storage.IterOptions{
			LowerKey: lowerKey,
			UpperKey: upperKey,
		})
		if err != nil {
			return err
		}
		defer iter.Release()

		for ok := iter.SeekToFirst(); ok; ok = iter.Next() {

			if len(rs.Items) > 0 && readSize+len(iter.Value()) > limitSize {
				break
			}

			logMeta, err := kvapi.LogDecode(bytesClone(iter.Value()))
			if err != nil {
				continue
			}

			if hitNum == 0 && logMeta.Id > (tokenItem.offset+1) {
				rs.LogOffsetOutrange = true
				hlog.Printf("info", "log-range out range, req offset %d, local offset %d",
					tokenItem.offset, logMeta.Id)
				break
			}

			if logMeta.Id <= tokenItem.offset {
				continue
			}

			tokenItem.offset = logMeta.Id

			readSize += len(iter.Value())
			hitNum += 1

			if p, ok := keyLogMap[string(logMeta.Key)]; ok {

				if logMeta.Version > p.meta.Version {

					readSize -= p.size
					p.size = len(iter.Value())
					p.meta = logMeta
					rs.Items[p.index] = logMeta
				}

			} else {
				keyLogMap[string(logMeta.Key)] = &innerLogRangeFilter{
					index: len(rs.Items),
					size:  len(iter.Value()),
					meta:  logMeta,
				}
				rs.Items = append(rs.Items, logMeta)
			}

			if len(rs.Items) >= limitNum || readSize >= limitSize {
				break
			}
		}

		return nil
	}

	for _, v := range token.nextIndex {
		store := it.storeMgr.store(v.store, dm.data.Id)
		if store == nil {
			rs.Status = newServiceStatus(kvapi.Status_ServerError, "store not setup")
			break
		}

		if err := storeIter(store, v, rs); err != nil {
			rs.Status = newServiceStatus(kvapi.Status_ServerError, err.Error())
			break
		}

		if len(rs.Items) >= limitNum || readSize >= limitSize || rs.LogOffsetOutrange {
			break
		}
	}

	if rs.LogOffsetOutrange {

		storeLogOffsets, err := dm.lookupAllStoreLogOffsets()
		if err != nil {
			rs.Status = newServiceStatus(kvapi.Status_ServerError, "")
			return rs
		}

		logToken, _ := newLogRangeToken("")
		logToken.indexApply(storeLogOffsets)

		rs.NextOffsetToken = logToken.encode()
		// hlog.Printf("info", "log out-range with token %v", logToken.data1)
	} else {
		rs.NextOffsetToken = token.encode()
		// hlog.Printf("info", "log next token %v", token.data1)
	}

	if rs.Status != nil && rs.Status.Code != 0 {
		return rs
	}

	if len(rs.Items) == 0 && !rs.LogOffsetOutrange {
		rs.Status = newServiceStatus(kvapi.Status_NotFound, "")
	} else {
		rs.Status = newServiceStatus(kvapi.Status_OK, "")
	}

	return rs
}
