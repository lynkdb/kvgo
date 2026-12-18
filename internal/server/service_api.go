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
	"context"
	"fmt"

	"github.com/sysinner/innerstack/v2/pkg/inauth"
	"google.golang.org/grpc"

	"github.com/lynkdb/kvgo/v2/pkg/kvapi"
)

type serviceApiImpl struct {
	kvapi.UnimplementedKvgoServer
	rpcServer *grpc.Server
	dbServer  *dbServer
}

var _ kvapi.KvgoServer = &serviceApiImpl{}

func (it *serviceApiImpl) Write(
	ctx context.Context,
	req *kvapi.WriteRequest,
) (*kvapi.ResultSet, error) {

	if req == nil {
		return newResultSetWithClientError("write request empty"), nil
	}

	tmap, rs := it.valid(ctx, req.Database, authPermDatabaseWrite)
	if rs != nil {
		return rs, nil
	}

	return it.write(tmap, req, ctx == nil), nil
}

func (it *serviceApiImpl) write(
	tmap *dbMap,
	req *kvapi.WriteRequest,
	allowInnerSync bool,
) *kvapi.ResultSet {

	if !allowInnerSync && kvapi.AttrAllow(req.Attrs, kvapi.Write_Attrs_InnerSync) {
		req.Attrs = kvapi.AttrRemove(req.Attrs, kvapi.Write_Attrs_InnerSync)
	}

	hit := tmap.lookupByKey(req.Key)
	if hit.replicaNum == 1 && len(hit.replicas) > 0 {
		return hit.replicas[0].Write(req)
	} else if hit.replicaNum > 1 {
		return it.dbServer.apiWrite(req, hit)
	}

	return newResultSetWithServerError(
		fmt.Sprintf("db(%s) write: server not ready", req.Database),
	)
}

func (it *serviceApiImpl) Delete(
	ctx context.Context,
	req *kvapi.DeleteRequest,
) (*kvapi.ResultSet, error) {

	if req == nil {
		return newResultSetWithClientError("delete request empty"), nil
	}

	tmap, rs := it.valid(ctx, req.Database, authPermDatabaseWrite)
	if rs != nil {
		return rs, nil
	}

	return it.delete(tmap, req, ctx == nil), nil
}

func (it *serviceApiImpl) delete(
	tmap *dbMap,
	req *kvapi.DeleteRequest,
	allowInnerSync bool,
) *kvapi.ResultSet {

	if !allowInnerSync && kvapi.AttrAllow(req.Attrs, kvapi.Write_Attrs_InnerSync) {
		req.Attrs = kvapi.AttrRemove(req.Attrs, kvapi.Write_Attrs_InnerSync)
	}

	hit := tmap.lookupByKey(req.Key)
	if hit.replicaNum == 1 && len(hit.replicas) > 0 {
		return hit.replicas[0].Delete(req)
	} else if hit.replicaNum > 1 {
		return it.dbServer.apiDelete(req, hit)
	}

	return newResultSetWithServerError("server not ready")
}

func (it *serviceApiImpl) Read(
	ctx context.Context,
	req *kvapi.ReadRequest,
) (*kvapi.ResultSet, error) {

	if req == nil {
		return newResultSetWithClientError("read request empty"), nil
	}

	tmap, rs := it.valid(ctx, req.Database, authPermDatabaseRead)
	if rs != nil {
		return rs, nil
	}

	return it.read(tmap, req), nil
}

func (it *serviceApiImpl) read(
	tmap *dbMap,
	req *kvapi.ReadRequest,
) *kvapi.ResultSet {

	hits := tmap.lookupByKeys(req.Keys)
	if len(hits) == 1 && hits[0].replicaNum == 1 && len(hits[0].replicas) > 0 {
		return hits[0].replicas[0].Read(req)
	} else if len(hits) > 0 {
		return it.dbServer.apiRead(req, hits)
	}

	return newResultSetWithServerError("server not ready")
}

func (it *serviceApiImpl) Range(
	ctx context.Context,
	req *kvapi.RangeRequest,
) (*kvapi.ResultSet, error) {

	if req == nil {
		return newResultSetWithClientError("range request empty"), nil
	}

	tmap, rs := it.valid(ctx, req.Database, authPermDatabaseRead)
	if rs != nil {
		return rs, nil
	}

	return it.rangeRead(tmap, req), nil
}

func (it *serviceApiImpl) rangeRead(
	tmap *dbMap,
	req *kvapi.RangeRequest,
) *kvapi.ResultSet {

	// auto force fix
	if bytes.Compare(req.LowerKey, req.UpperKey) > 0 {
		req.LowerKey, req.UpperKey = req.UpperKey, req.LowerKey
	}

	hits := tmap.lookupByRange(req.LowerKey, req.UpperKey, req.Revert)
	if len(hits) == 1 && hits[0].replicaNum == 1 && len(hits[0].replicas) > 0 &&
		len(hits[0].lowerKey) == 0 && len(hits[0].upperKey) == 0 {
		return hits[0].replicas[0].Range(req)
	} else if len(hits) > 0 {
		return it.dbServer.apiRange(req, hits)
	}

	return newResultSetWithServerError("server not ready")
}

func (it *serviceApiImpl) Batch(
	ctx context.Context,
	breq *kvapi.BatchRequest,
) (*kvapi.BatchResponse, error) {

	var (
		av  inauth.AppValidator
		err error
	)
	if ctx != nil {
		av, err = appAuthParse(ctx, it.dbServer.keyMgr)
		if err != nil {
			return newBatchResponse(kvapi.Status_AuthDeny, err.Error()), nil
		}
	}

	if err := breq.Valid(); err != nil {
		return newBatchResponse(kvapi.Status_InvalidArgument, err.Error()), nil
	}

	if !kvapi.DatabaseNameRX.MatchString(breq.Database) {
		return newBatchResponse(kvapi.Status_InvalidArgument,
			"invalid database name ("+breq.Database+")"), nil
	}

	var (
		needRead  bool
		needWrite bool
	)
	for _, req := range breq.Items {
		switch req.Value.(type) {
		case *kvapi.RequestUnion_Write, *kvapi.RequestUnion_Delete:
			needWrite = true
		case *kvapi.RequestUnion_Read, *kvapi.RequestUnion_Range:
			needRead = true
		}
	}

	if ctx != nil {
		if needWrite && !authAllow(av, breq.Database, authPermDatabaseWrite) {
			return newBatchResponse(kvapi.Status_AuthDeny,
				"access denied on database ("+breq.Database+")"), nil
		}
		if needRead && !authAllow(av, breq.Database, authPermDatabaseRead) {
			return newBatchResponse(kvapi.Status_AuthDeny,
				"access denied on database ("+breq.Database+")"), nil
		}
		if !needRead && !needWrite && !authAllow(av, breq.Database, "") {
			return newBatchResponse(kvapi.Status_AuthDeny,
				"access denied on database ("+breq.Database+")"), nil
		}
	}

	tmap := it.dbServer.dbMapMgr.getByName(breq.Database)
	if tmap == nil {
		return newBatchResponse(kvapi.Status_NotFound, "database not found"), nil
	}

	var (
		brs            kvapi.BatchResponse
		allowInnerSync = (ctx == nil)
		ok             = 0
	)

	for _, req := range breq.Items {
		var rs *kvapi.ResultSet
		switch v := req.Value.(type) {
		case *kvapi.RequestUnion_Write:
			if v.Write.Database == "" {
				v.Write.Database = breq.Database
			}
			rs = it.write(tmap, v.Write, allowInnerSync)

		case *kvapi.RequestUnion_Delete:
			if v.Delete.Database == "" {
				v.Delete.Database = breq.Database
			}
			rs = it.delete(tmap, v.Delete, allowInnerSync)

		case *kvapi.RequestUnion_Read:
			if v.Read.Database == "" {
				v.Read.Database = breq.Database
			}
			rs = it.read(tmap, v.Read)

		case *kvapi.RequestUnion_Range:
			if v.Range.Database == "" {
				v.Range.Database = breq.Database
			}
			rs = it.rangeRead(tmap, v.Range)

		default:
			rs = newResultSetWithClientError("invalid request type #service-api")
		}

		brs.Items = append(brs.Items, rs)
		if rs.OK() {
			ok += 1
		} else if brs.StatusMessage == "" {
			brs.StatusCode = rs.StatusCode
			brs.StatusMessage = rs.StatusMessage
		}
	}

	if ok == len(breq.Items) {
		brs.StatusCode = kvapi.Status_OK
	}

	return &brs, nil
}

func (it *serviceApiImpl) valid(ctx context.Context, dbName, perm string) (*dbMap, *kvapi.ResultSet) {

	if !kvapi.DatabaseNameRX.MatchString(dbName) {
		return nil, newResultSetWithClientError("invalid database name (" + dbName + ")")
	}

	if s := it.auth(ctx, dbName, perm); s != nil {
		return nil, s
	}

	tbl := it.dbServer.dbMapMgr.getByName(dbName)
	if tbl == nil {
		return nil, newResultSet(kvapi.Status_NotFound, "database not found")
	}

	return tbl, nil
}

func (it *serviceApiImpl) auth(ctx context.Context, dbName, perm string) *kvapi.ResultSet {

	if ctx != nil {

		av, err := appAuthParse(ctx, it.dbServer.keyMgr)
		if err != nil {
			return newResultSet(kvapi.Status_AuthDeny, err.Error())
		}

		if !authAllow(av, dbName, perm) {
			return newResultSet(kvapi.Status_AuthDeny,
				"access denied on database ("+dbName+")")
		}
	}

	return nil
}
