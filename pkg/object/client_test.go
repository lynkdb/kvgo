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

package object

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lynkdb/kvgo/v2/internal/server"
	"github.com/lynkdb/kvgo/v2/pkg/client"
	"github.com/lynkdb/kvgo/v2/pkg/kvapi"
)

func Test_Client(t *testing.T) {

	ak := server.NewSystemAccessKey()
	ak.Id = "00000000"
	ak.Secret = "f7HzVuCwOaqvUcsFN5AYGLGYNEfubi47tHF607Jh"

	cc := &client.Config{
		Addr:      fmt.Sprintf("127.0.0.1:%d", 9566),
		AccessKey: ak,
	}

	c, err := cc.NewClient()
	if err != nil {
		t.Fatal(err)
	}
	if c != nil {
		_ = c.Close()
	}
}

type memKVClient struct {
	mu   sync.RWMutex
	data map[string][]byte
}

func newMemKVClient() *memKVClient {
	return &memKVClient{
		data: map[string][]byte{},
	}
}

func (m *memKVClient) Read(req *kvapi.ReadRequest) *kvapi.ResultSet {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rs := &kvapi.ResultSet{StatusCode: kvapi.Status_OK}
	for _, k := range req.Keys {
		v, ok := m.data[string(k)]
		if !ok {
			if len(req.Keys) == 1 {
				rs.StatusCode = kvapi.Status_NotFound
				return rs
			}
			continue
		}
		cp := make([]byte, len(v))
		copy(cp, v)
		rs.Items = append(rs.Items, &kvapi.KeyValue{
			Key:   k,
			Value: cp,
			Meta:  &kvapi.Meta{Version: 1},
		})
	}
	return rs
}

func (m *memKVClient) Write(req *kvapi.WriteRequest) *kvapi.ResultSet {
	if err := req.Valid(); err != nil {
		return &kvapi.ResultSet{StatusCode: kvapi.Status_InvalidArgument, StatusMessage: err.Error()}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(req.Value))
	copy(cp, req.Value)
	m.data[string(req.Key)] = cp
	return &kvapi.ResultSet{StatusCode: kvapi.Status_OK}
}

func (m *memKVClient) Delete(req *kvapi.DeleteRequest) *kvapi.ResultSet {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, string(req.Key))
	return &kvapi.ResultSet{StatusCode: kvapi.Status_OK}
}

func (m *memKVClient) Range(req *kvapi.RangeRequest) *kvapi.ResultSet {
	return &kvapi.ResultSet{StatusCode: kvapi.Status_NotFound}
}

func (m *memKVClient) Batch(req *kvapi.BatchRequest) *kvapi.BatchResponse {
	return &kvapi.BatchResponse{StatusCode: kvapi.Status_OK}
}

func (m *memKVClient) SetDatabase(name string) kvapi.Client                      { return m }
func (m *memKVClient) NewReader(key []byte, keys ...[]byte) kvapi.ClientReader   { return nil }
func (m *memKVClient) NewRanger(lowerKey, upperKey []byte) kvapi.ClientRanger    { return nil }
func (m *memKVClient) NewWriter(key []byte, value interface{}) kvapi.ClientWriter { return nil }
func (m *memKVClient) NewDeleter(key []byte) kvapi.ClientDeleter                 { return nil }
func (m *memKVClient) Flush() error                                              { return nil }
func (m *memKVClient) Close() error                                              { return nil }

func Test_ObjectPutAndRead_BlockSizeBoundaries(t *testing.T) {
	const blockSize = 2 << 20 // BlockSize_2M

	tests := []struct {
		name string

		size int64
	}{
		{name: "empty_file", size: 0},
		{name: "small_file", size: 1024},
		{name: "exact_1x_block_size", size: blockSize},
		{name: "exact_2x_block_size", size: blockSize * 2},
		{name: "non_multiple_multi_block", size: blockSize + 12345},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			kv := newMemKVClient()
			oc, err := NewObjectClient(kv)
			if err != nil {
				t.Fatal(err)
			}

			want := make([]byte, tc.size)
			if tc.size > 0 {
				if _, err := rand.Read(want); err != nil {
					t.Fatal(err)
				}
			}

			fp := filepath.Join(t.TempDir(), tc.name+".bin")
			if err := os.WriteFile(fp, want, 0600); err != nil {
				t.Fatal(err)
			}

			objPath := "/bucket/" + tc.name
			if rs := oc.Put(objPath, fp); !rs.OK() {
				t.Fatalf("Put(%d) failed: %s", tc.size, rs.ErrorMessage())
			}

			reader, err := oc.Open(objPath)
			if err != nil {
				t.Fatalf("Open(%d) failed: %v", tc.size, err)
			}
			got, err := io.ReadAll(reader)
			if err != nil {
				t.Fatalf("ReadAll(%d) failed: %v", tc.size, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("data mismatch for size %d: got %d bytes", tc.size, len(got))
			}
		})
	}
}
