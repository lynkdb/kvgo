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
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hooto/hlog4g/hlog"
	"github.com/hooto/htoml4g/htoml"
	ps_cpu "github.com/shirou/gopsutil/v4/cpu"
	"github.com/sysinner/innerstack/v2/pkg/inauth"
	"github.com/sysinner/innerstack/v2/pkg/inmetrics"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/lynkdb/lynkapi/go/lynkapi"

	"github.com/lynkdb/kvgo/v2/internal/utils"
	"github.com/lynkdb/kvgo/v2/pkg/kvapi"
	"github.com/lynkdb/kvgo/v2/pkg/storage"
	_ "github.com/lynkdb/kvgo/v2/pkg/storage/pebble"
)

const (
	AppName = "kvgo"
)

var (
	version = "2.0.0"
	release = "dev.0"

	Prefix = "./"

	serverMut sync.Mutex
)

type dbServer struct {
	mu     sync.Mutex
	jobMu  sync.Mutex
	taskMu sync.Mutex
	mum    sync.Map

	pid uint64

	cfg     Config
	cfgFile string

	grpcServer *grpc.Server
	httpServer *http.Server

	api         *serviceApiImpl
	apiInternal *serviceApiInternalImpl

	dbSystem *dbReplica

	jobSetupMut sync.Mutex

	storeMgr *storeManager

	keyMgr *inauth.AccessKeyManager

	dbMapMgr *dbMapMgr

	transferMgr *transferManager

	incrMgr *dbIncrManager

	auditLogger *auditLogWriter

	once sync.Once

	status         dbServerStatus
	localSysStatus *kvapi.SysNodeStatus

	closeFlag atomic.Bool
	closeCh   chan struct{}
	closeMu   sync.Mutex
	closegw   sync.WaitGroup
}

type dbServerStatus struct {
	Uptime  int64        `json:"uptime"`
	Version string       `json:"version"`
	Release string       `json:"release"`
	CpuInfo cpuInfoStats `json:"cpu_info"`
}

type cpuInfoStats struct {
	Cores     int32  `json:"cores"`
	ModelName string `json:"model_name"`
	Mhz       int32  `json:"mhz"`
}

func Setup(ver, rel string) (*dbServer, error) {

	version = ver
	release = rel

	if p, err := filepath.Abs(filepath.Dir(os.Args[0]) + "/.."); err != nil {
		Prefix = "/opt/lynkdb/" + AppName
	} else {
		Prefix = p
	}

	var (
		cfgFile = Prefix + "/etc/kvgo-server.toml"
		cfg     Config
	)

	err := htoml.DecodeFromFile(cfgFile, &cfg)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	return dbServerSetup(cfgFile, cfg)
}

func dbServerSetup(cfgFile string, cfg Config) (*dbServer, error) {

	serverMut.Lock()
	defer serverMut.Unlock()

	if cfg.Server.Bind == "" {
		cfg.Server.Bind = "127.0.0.1:9566"
	}

	if cfg.Storage.DataDirectory == "" {
		cfg.Storage.DataDirectory = Prefix + "/var/data"
	}

	cfg.Reset()

	storeMgr := newStoreManager()

	srv := &dbServer{
		pid:         randUint64(),
		cfg:         cfg,
		cfgFile:     cfgFile,
		keyMgr:      inauth.NewAccessKeyManager(),
		storeMgr:    storeMgr,
		dbMapMgr:    newDatabaseMapMgr(&cfg, storeMgr),
		transferMgr: newTransferManager(),
		auditLogger: &auditLogWriter{
			dir: Prefix + "/var/log",
		},
		status: dbServerStatus{
			Uptime:  time.Now().Unix(),
			Version: version,
			Release: release,
		},
		localSysStatus: &kvapi.SysNodeStatus{
			Caps: map[string]*kvapi.SysCapacity{},
		},
		closeCh: make(chan struct{}),
	}

	if cs, err := ps_cpu.Info(); err == nil && len(cs) > 0 {
		srv.status.CpuInfo = cpuInfoStats{
			ModelName: cs[0].ModelName,
			Cores:     cs[0].Cores,
			Mhz:       int32(cs[0].Mhz),
		}
	}

	if err := srv.ConfigFlush(); err != nil {
		return nil, err
	}

	testPrintf("prefix %s", Prefix)

	{
		if err := srv.dbSystemSetup(); err != nil {
			hlog.Printf("error", "kvgo stores setup error %s", err.Error())
			return nil, err
		}

		srv.auditLogger.kv = srv.dbSystem
	}

	{
		if err := srv.dbStoresSetup(); err != nil {
			hlog.Printf("error", "kvgo stores setup error %s", err.Error())
			return nil, err
		}
	}

	{
		// srv.apiAdmin = &serviceAdminImpl{
		// 	dbServer: srv,
		// }

		srv.api = &serviceApiImpl{
			dbServer: srv,
		}

		srv.apiInternal = &serviceApiInternalImpl{
			dbServer:       srv,
			serviceApiImpl: srv.api,
		}

	}

	{
		if err := srv.jobSetup(); err != nil {
			hlog.Printf("error", "kvgo job setup error %s", err.Error())
			return nil, err
		}
	}

	{
		if err := srv.jobStoreStatusRefresh(); err != nil {
			hlog.Printf("error", "kvgo job store status refresh error %s", err.Error())
		}
	}

	{
		if srv.cfg.Server.HttpPort > 0 &&
			(srv.cfg.Server.PprofEnable || srv.cfg.Server.MetricsEnable) {

			mux := http.NewServeMux()
			if srv.cfg.Server.MetricsEnable {
				mux.HandleFunc("/metrics", inmetrics.HttpHandler)
			}
			if srv.cfg.Server.PprofEnable {
				mux.HandleFunc("/debug/pprof/", pprof.Index)
				mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
				mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
				mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
				mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
			}

			httpBind := srv.cfg.Server.HttpBind
			if httpBind == "" && srv.cfg.Server.PprofEnable {
				httpBind = "127.0.0.1"
			}
			httpAddr := fmt.Sprintf("%s:%d", httpBind, srv.cfg.Server.HttpPort)
			ln, err := net.Listen("tcp", httpAddr)
			if err != nil {
				return nil, err
			}
			srv.httpServer = &http.Server{
				Handler: mux,
			}
			go func() {
				if err := srv.httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
					hlog.Printf("warn", "%s http serve err %s", AppName, err.Error())
				}
			}()

			hlog.Printf("info", "%s http listen %s ok", AppName, httpAddr)
		}
	}

	{
		if err := srv.keyMgrSetup(); err != nil {
			return nil, err
		}

		if err := srv.netSetup(); err != nil {
			hlog.Printf("error", "kvgo net setup error %s", err.Error())
			return nil, err
		}
	}

	err := srv.ConfigFlush()
	if err != nil {
		return nil, err
	}

	srv.auditLogger.Put("server-start", srv.status)

	go srv.once.Do(srv.jobOnce)

	go srv.taskRun()

	return srv, nil
}

func (it *dbServer) dbSystemSetup() error {

	var (
		dir = filepath.Clean(
			fmt.Sprintf(
				"%s/%08d_%s",
				it.cfg.Storage.DataDirectory,
				sysDatabaseStoreId,
				storage.DriverV2,
			),
		)
		opts = &storage.Options{
			DataDirectory:   dir,
			WriteBufferSize: 2,
			BlockCacheSize:  2,
			MaxTableSize:    8,
			MaxOpenFiles:    20,
			Compression:     "snappy",
		}
	)

	testPrintf("server %d, system dir %s", it.pid, dir)

	store, err := storage.Open(storage.DriverV2, opts)
	if err != nil {
		return err
	}

	tdb, err := NewDatabase(
		store,
		sysDatabaseId,
		sysDatabaseName,
		1,
		2,
		&it.cfg,
		replicaSharedStore(true),
	)
	if err != nil {
		return err
	}
	it.dbSystem = tdb

	if incr, err := newIncrManager(store); err != nil {
		return err
	} else {
		it.incrMgr = incr
		it.dbMapMgr.incrMgr = incr // TODO
	}

	tm := it.dbMapMgr.syncDatabase(&kvapi.Meta{}, &kvapi.Database{
		Id:         sysDatabaseId,
		Name:       sysDatabaseName,
		ReplicaNum: minReplicaCap,
	})

	tm.syncMap(&kvapi.Meta{}, &kvapi.DatabaseMap{
		Id: sysDatabaseId,
		Shards: []*kvapi.DatabaseMap_Shard{
			{
				Id:     1,
				Action: kShardSetup_In,
				Replicas: []*kvapi.DatabaseMap_Replica{
					{
						Id:      2,
						StoreId: sysDatabaseStoreId,
						Action:  kReplicaSetup_In,
					},
				},
				Updated: timesec(),
			},
		},
	})

	it.storeMgr.syncStore(sysDatabaseStoreId, sysDatabaseId, store)

	return nil
}

func (it *dbServer) ConfigFlush() error {
	return htoml.EncodeToFile(it.cfg, it.cfgFile, nil)
}

func (it *dbServer) keyMgrSetup() error {

	if it.cfg.Server.AccessKey == nil {
		return errors.New("no [server.access_key] setup")
	}

	it.keyMgr.Set(it.cfg.Server.AccessKey)

	for _, role := range defaultRoles {
		it.keyMgr.SetRole(role)
	}

	return nil
}

func grpcRecoveryUnaryInterceptor(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (resp any, err error) {
	defer func() {
		if r := recover(); r != nil {
			hlog.Printf("error", "grpc unary panic in %s: %v\n%s",
				info.FullMethod, r, string(debug.Stack()))
			err = status.Errorf(codes.Internal, "internal server error")
		}
	}()
	return handler(ctx, req)
}

func grpcRecoveryStreamInterceptor(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) (err error) {
	defer func() {
		if r := recover(); r != nil {
			hlog.Printf("error", "grpc stream panic in %s: %v\n%s",
				info.FullMethod, r, string(debug.Stack()))
			err = status.Errorf(codes.Internal, "internal server error")
		}
	}()
	return handler(srv, ss)
}

func (it *dbServer) netSetup() error {

	serverCfg := &lynkapi.ServerConfig{
		Bind: it.cfg.Server.Bind,
	}

	serverOptions := []grpc.ServerOption{
		grpc.MaxMsgSize(grpcMsgByteMax * 2),
		grpc.MaxSendMsgSize(grpcMsgByteMax * 2),
		grpc.MaxRecvMsgSize(grpcMsgByteMax * 2),
		grpc.ConnectionTimeout(61 * time.Second),
		grpc.UnaryInterceptor(grpcRecoveryUnaryInterceptor),
		grpc.StreamInterceptor(grpcRecoveryStreamInterceptor),
	}

	if it.cfg.Server.AuthTLSCert != nil {
		if it.cfg.Server.AuthTLSCert.ServerCertData == "" ||
			it.cfg.Server.AuthTLSCert.ServerKeyData == "" {
			return errors.New("auth_tls_cert configured but cert or key data is empty")
		}

		serverCfg.TLSCert = &lynkapi.TLSCertConfig{
			KeyFile:  it.cfg.Server.AuthTLSCert.ServerKeyFile,
			KeyData:  it.cfg.Server.AuthTLSCert.ServerKeyData,
			CertFile: it.cfg.Server.AuthTLSCert.ServerCertFile,
			CertData: it.cfg.Server.AuthTLSCert.ServerCertData,
		}

		cert, err := tls.X509KeyPair(
			[]byte(it.cfg.Server.AuthTLSCert.ServerCertData),
			[]byte(it.cfg.Server.AuthTLSCert.ServerKeyData))
		if err != nil {
			return err
		}
		serverOptions = append(serverOptions, grpc.Creds(credentials.NewServerTLSFromCert(&cert)))
	}

	lynkServer, err := lynkapi.NewServer(serverCfg)
	if err != nil {
		return err
	}

	// Replace the underlying gRPC server with one carrying panic recovery interceptors.
	lynkServer.GrpcServer = grpc.NewServer(serverOptions...)
	it.grpcServer = lynkServer.GrpcServer

	if it.api == nil {
		it.api = &serviceApiImpl{
			rpcServer: lynkServer.GrpcServer,
			dbServer:  it,
		}
	} else {
		it.api.rpcServer = lynkServer.GrpcServer
	}

	if it.apiInternal == nil {
		it.apiInternal = &serviceApiInternalImpl{
			rpcServer:      lynkServer.GrpcServer,
			dbServer:       it,
			serviceApiImpl: it.api,
		}
	} else {
		it.apiInternal.rpcServer = lynkServer.GrpcServer
	}

	kvapi.RegisterKvgoServer(lynkServer.GrpcServer, it.api)
	kvapi.RegisterKvgoInternalServer(lynkServer.GrpcServer, it.apiInternal)

	lynkServer.Service.RegisterService(&AdminService{
		dbServer: it,
	})

	if err := lynkServer.Run(); err != nil {
		return err
	}

	return nil
}

func (it *dbServer) dbStoresSetup() error {

	var (
		vols = []*ConfigStore{}
		volm = map[string]*ConfigStore{}
	)

	for _, vol := range it.cfg.Storage.Stores {
		if vol == nil {
			continue
		}
		vol.Mountpoint = filepath.Clean(vol.Mountpoint)

		var item ConfigStoreSetupMeta
		err := utils.JsonDecodeFromFile(vol.Mountpoint+"/.kvgo.store.json", &item)
		if err != nil {
			if !os.IsNotExist(err) {
				return err
			}
			item.UniId = utils.RandUint64HexString()
			item.Engine = storage.DefaultDriver
			item.Created = uint64(time.Now().Unix())
		}
		item.Updated = uint64(time.Now().Unix())
		item.LoadCycleCount += 1

		if err = utils.JsonEncodeToFile(vol.Mountpoint+"/.kvgo.store.json", &item); err != nil {
			return err
		}

		if vol.UniId == "" {
			vol.UniId = item.UniId
		}

		if vol.Engine == "" {
			vol.Engine = item.Engine
		}

		if item.UniId != vol.UniId {
			return fmt.Errorf("store (%s) setup fail : id conflict", vol.Mountpoint)
		}

		vols = append(vols, vol)
		volm[vol.UniId] = vol
	}

	var (
		offset        = nsSysStore("")
		cutset        = nsSysStore("z")
		hitNum uint64 = 0
		incrId uint64 = 10
	)

	for !it.isClosed() {
		req := kvapi.NewRangeRequest(offset, cutset).SetLimit(kDatabaseInstanceMax)

		rs := it.dbSystem.Range(req)
		if rs.NotFound() {
			break
		} else if !rs.OK() {
			return rs.Error()
		}

		for _, item := range rs.Items {

			hitNum += 1

			var obj kvapi.SysStoreDescriptor
			if err := item.JsonDecode(&obj); err != nil {
				return err
			}

			if incrId < obj.Id {
				incrId = obj.Id
			}

			if vol, ok := volm[obj.UniId]; ok {
				if vol.StoreId > 0 && vol.StoreId != obj.Id {
					return fmt.Errorf("store (%s) setup fail : id conflict", vol.Mountpoint)
				}
				vol.StoreId = obj.Id
			}

			it.auditLogger.Put("storage-load-store", &obj)

			hlog.Printf("info", "load store %s", string(jsonEncode(&obj)))

			offset = item.Key
		}

		if !rs.NextResultSet {
			break
		}
	}

	jsonPrint("vols", vols)

	if incrId < hitNum {
		return errors.New("store init internal error")
	}

	jsonPrint("vols", vols)

	for _, vol := range vols {
		//
		if vol.StoreId == 0 {

			incrId += 1

			store := kvapi.SysStoreDescriptor{
				Id:      incrId,
				UniId:   vol.UniId,
				Created: timesec(),
			}

			js := jsonEncode(&store)

			wr := kvapi.NewWriteRequest(nsSysStore(store.UniId), js)
			wr.Database = sysDatabaseName
			wr.CreateOnly = true

			rs := it.dbSystem.Write(wr)
			if !rs.OK() {
				return rs.Error()
			}

			it.auditLogger.Put(
				"storage",
				"init uni-id %s, id %d, dir %s",
				store.UniId,
				store.Id,
				vol.Mountpoint,
			)
			vol.StoreId = incrId

			hlog.Printf("warn", "store init %s", string(js))
		}

		hlog.Printf("warn", "setup store %v", *vol)

		jsonPrint("vol set config", vol)
		it.storeMgr.setConfig(vol)
	}

	return nil
}

func (it *dbServer) isClosed() bool {
	return it.closeFlag.Load()
}

func (it *dbServer) jobEnter() bool {
	it.closeMu.Lock()
	defer it.closeMu.Unlock()
	if it.closeFlag.Load() {
		return false
	}
	it.closegw.Add(1)
	return true
}

func (it *dbServer) jobLeave() {
	it.closegw.Done()
}

func (it *dbServer) Close() error {

	it.closeMu.Lock()
	if it.closeFlag.Load() {
		it.closeMu.Unlock()
		return nil
	}
	it.closeFlag.Store(true)
	if it.closeCh != nil {
		close(it.closeCh)
	}
	it.closeMu.Unlock()

	if it.httpServer != nil {
		it.httpServer.Close()
	}

	if it.grpcServer != nil {
		it.grpcServer.GracefulStop()
	}

	it.closegw.Wait()

	it.dbMapMgr.iter(func(tbl *dbMap) {
		tbl.Close()
	})
	if it.dbSystem != nil {
		it.dbSystem.Close()
	}

	it.storeMgr.closeAll()

	return nil
}
