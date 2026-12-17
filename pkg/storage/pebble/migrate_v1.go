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
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"

	pebblev1 "github.com/cockroachdb/pebble"
	pebblev2 "github.com/cockroachdb/pebble/v2"
	v1vfs "github.com/cockroachdb/pebble/vfs"
	v1atomicfs "github.com/cockroachdb/pebble/vfs/atomicfs"

	"github.com/lynkdb/kvgo/v2/pkg/storage"
)

// detectLegacyV1Format inspects dir to determine whether an existing store
// requires ratcheting via Pebble v1 before opening with Pebble v2.
func detectLegacyV1Format(dir string) (needsMigration bool, currentVersion uint64, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, 0, nil
		}
		return false, 0, err
	}

	var (
		hasFormatMarker bool
		hasLegacyFiles  bool
	)
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "marker.format-version.") {
			hasFormatMarker = true
		} else if name == "CURRENT" ||
			strings.HasPrefix(name, "MANIFEST-") ||
			strings.HasPrefix(name, "marker.manifest.") {
			hasLegacyFiles = true
		}
	}

	if hasFormatMarker {
		versStr, err := v1atomicfs.ReadMarker(v1vfs.Default, dir, "format-version")
		if err != nil {
			return false, 0, err
		}
		v, err := strconv.ParseUint(versStr, 10, 64)
		if err != nil {
			return false, 0, fmt.Errorf("parse pebble format version %q: %w", versStr, err)
		}
		if v < uint64(pebblev2.FormatMinSupported) {
			return true, v, nil
		}
		return false, v, nil
	}

	if hasLegacyFiles {
		return true, uint64(pebblev1.FormatMostCompatible), nil
	}

	return false, 0, nil
}

// migrateFromV1IfNeeded ratchets an existing Pebble v1 database whose on-disk
// format version is below pebblev2.FormatMinSupported up to FormatFlushableIngest.
func migrateFromV1IfNeeded(dir string, opts *storage.Options) error {
	needsMigration, currentVer, err := detectLegacyV1Format(dir)
	if err != nil || !needsMigration {
		return err
	}

	log.Printf("storage pebble migrate %s from format version %d to %d",
		dir, currentVer, pebblev1.FormatFlushableIngest)

	v1Comp := pebblev1.SnappyCompression
	switch opts.Compression {
	case "none":
		v1Comp = pebblev1.NoCompression
	case "zstd":
		v1Comp = pebblev1.ZstdCompression
	}

	v1Opts := &pebblev1.Options{
		FormatMajorVersion: pebblev1.FormatFlushableIngest,
		MemTableSize:       uint64(opts.WriteBufferSize) << 20,
		MaxOpenFiles:       opts.MaxOpenFiles,
		Levels:             make([]pebblev1.LevelOptions, 7),
	}
	for i := range v1Opts.Levels {
		v1Opts.Levels[i].Compression = v1Comp
	}

	db, err := pebblev1.Open(dir, v1Opts)
	if err != nil {
		return fmt.Errorf("pebble v1 migration open %s: %w", dir, err)
	}

	if err := db.Flush(); err != nil {
		_ = db.Close()
		return fmt.Errorf("pebble v1 migration flush %s: %w", dir, err)
	}

	if err := db.Close(); err != nil {
		return fmt.Errorf("pebble v1 migration close %s: %w", dir, err)
	}

	log.Printf("storage pebble migrate %s to format version %d ok",
		dir, pebblev1.FormatFlushableIngest)
	return nil
}
