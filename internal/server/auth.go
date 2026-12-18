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
	"sync"

	"github.com/sysinner/innerstack/v2/pkg/inauth"
	"google.golang.org/grpc/credentials"
)

const (
	authKeyAccessKeySystem   = "00000000"
	authKeyAccessKeyClient01 = "00000001"
)

func authKeyDefault() *inauth.AccessKey {
	return &inauth.AccessKey{
		Id:     authKeyAccessKeySystem,
		Secret: "<empty>",
	}
}

func NewSystemAccessKey() *inauth.AccessKey {
	key := inauth.NewAccessKey()
	key.Id = authKeyAccessKeySystem
	key.Roles = []string{"sa"}
	key.Scopes = []string{"*"}
	return key
}

type safePerRPCCredentials struct {
	mu   sync.Mutex
	base credentials.PerRPCCredentials
}

func (it *safePerRPCCredentials) GetRequestMetadata(
	ctx context.Context,
	uri ...string,
) (map[string]string, error) {
	it.mu.Lock()
	defer it.mu.Unlock()
	return it.base.GetRequestMetadata(ctx, uri...)
}

func (it *safePerRPCCredentials) RequireTransportSecurity() bool {
	return it.base.RequireTransportSecurity()
}

func newAppCredential(key *inauth.AccessKey) credentials.PerRPCCredentials {
	return &safePerRPCCredentials{
		base: inauth.NewGrpcAppCredential(key),
	}
}

func appAuthParse(
	ctx context.Context,
	keyMgr *inauth.AccessKeyManager,
) (inauth.AppValidator, error) {
	if ctx != nil {
		if av := inauth.AppContext(ctx); av != nil && av.AccessKey().Id != "" {
			return av, nil
		}
	}
	return inauth.NewGrpcAppValidator(ctx, keyMgr)
}

func roleHasPermission(roles []string, perm string) bool {
	for _, rname := range roles {
		for _, role := range defaultRoles {
			if role.Name == rname {
				for _, p := range role.Permissions {
					if p == perm {
						return true
					}
				}
			}
		}
	}
	return false
}

func authAllow(av inauth.AppValidator, dbName, perm string) bool {
	if av == nil {
		return false
	}

	if dbName == sysDatabaseName || perm == authPermSysAll {
		return av.Allow(authPermSysAll)
	}

	if av.Allow(authPermSysAll) {
		return true
	}

	if perm == "" {
		return av.Allow(AuthScopeDatabase) || av.Allow(AuthScopeDatabase+"/"+dbName)
	}

	if av.Allow(perm) {
		return true
	}

	ak := av.AccessKey()
	roleOK := len(ak.Roles) == 0 || roleHasPermission(ak.Roles, perm)

	switch perm {
	case authPermDatabaseRead:
		if av.Allow(AuthScopeDatabase+":ro") || av.Allow(AuthScopeDatabase+"/"+dbName+":ro") {
			return true
		}
		if (av.Allow(AuthScopeDatabase) || av.Allow(AuthScopeDatabase+"/"+dbName)) && roleOK {
			return true
		}

	case authPermDatabaseWrite:
		if av.Allow(AuthScopeDatabase+":rw") || av.Allow(AuthScopeDatabase+"/"+dbName+":rw") {
			return true
		}
		if (av.Allow(AuthScopeDatabase) || av.Allow(AuthScopeDatabase+"/"+dbName)) && roleOK {
			return true
		}
	}

	return false
}
