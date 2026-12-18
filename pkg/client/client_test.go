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

package client

import (
	"testing"

	"github.com/sysinner/innerstack/v2/pkg/inauth"
	"google.golang.org/grpc/connectivity"
)

func Test_ClientPool_CloseRefCount(t *testing.T) {
	ak := inauth.NewAccessKey()
	cfg := &Config{
		Addr:      "127.0.0.1:19566",
		AccessKey: ak,
	}

	c1, err := cfg.NewClient()
	if err != nil {
		t.Fatal(err)
	}
	c2, err := cfg.NewClient()
	if err != nil {
		t.Fatal(err)
	}

	cc1 := c1.(*clientConn)
	cc2 := c2.(*clientConn)
	if cc1.rpcConn != cc2.rpcConn {
		t.Fatal("expected c1 and c2 to share pooled grpc.ClientConn")
	}

	// Closing c1 must NOT close the shared connection while c2 is still open.
	if err := c1.Close(); err != nil {
		t.Fatal(err)
	}
	// Idempotent double close must not decrement refs again.
	if err := c1.Close(); err != nil {
		t.Fatal(err)
	}

	if cc2.rpcConn.GetState() == connectivity.Shutdown {
		t.Fatal("shared grpc.ClientConn was shut down while c2 is still active")
	}

	// Closing c2 should release and remove the entry from rpcClientConns.
	if err := c2.Close(); err != nil {
		t.Fatal(err)
	}

	rpcClientMu.Lock()
	_, stillPooled := rpcClientConns[cc2._ak]
	rpcClientMu.Unlock()
	if stillPooled {
		t.Fatal("expected pooled connection entry removed after last client closed")
	}
}
