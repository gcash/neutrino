package neutrino

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gcash/bchd/chaincfg"
	"github.com/gcash/bchd/chaincfg/chainhash"
	"github.com/gcash/bchd/wire"
	"github.com/gcash/bchwallet/walletdb"
	"github.com/gcash/neutrino/headerfs"
)

// headerStoresDir returns a data directory with a database, and removes it
// once the test ends, as far as it can.
func headerStoresDir(t *testing.T) (string, walletdb.DB) {
	t.Helper()
	dir, err := os.MkdirTemp("", "neutrino")
	if err != nil {
		t.Fatal(err)
	}
	db, err := walletdb.Create("bdb", filepath.Join(dir, "neutrino.db"), true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Close()
		_ = os.RemoveAll(dir)
	})
	return dir, db
}

// writeTestChain writes n block headers after the genesis block, and the
// filter headers of the first of them to each filter store given, and
// returns the block hashes by height.
func writeTestChain(t *testing.T, blocks headerfs.BlockHeaderStore, n uint32,
	filters map[*headerfs.FilterHeaderStore]uint32) []chainhash.Hash {

	t.Helper()
	genesis, _, err := blocks.ChainTip()
	if err != nil {
		t.Fatal(err)
	}
	hashes := []chainhash.Hash{genesis.BlockHash()}
	var headers []headerfs.BlockHeader
	for h := uint32(1); h <= n; h++ {
		header := &wire.BlockHeader{
			PrevBlock: hashes[h-1],
			Timestamp: time.Unix(time.Now().Unix(), 0),
			Nonce:     h,
		}
		hashes = append(hashes, header.BlockHash())
		headers = append(headers, headerfs.BlockHeader{BlockHeader: header, Height: h})
	}
	if err := blocks.WriteHeaders(headers...); err != nil {
		t.Fatal(err)
	}
	for store, tip := range filters {
		var filterHeaders []headerfs.FilterHeader
		for h := uint32(1); h <= tip; h++ {
			filterHeaders = append(filterHeaders, headerfs.FilterHeader{
				HeaderHash: hashes[h],
				FilterHash: chainhash.HashH([]byte{byte(h), byte(tip)}),
				Height:     h,
			})
		}
		if err := store.WriteHeaders(filterHeaders...); err != nil {
			t.Fatal(err)
		}
	}
	return hashes
}

// TestRollBackOtherFilterHeaders checks that a reorg rolls back the filter
// headers of the type a service doesn't sync too, which share the index of
// the blocks, so that a service that syncs that type opens them again at the
// block the chain went back to.
func TestRollBackOtherFilterHeaders(t *testing.T) {
	dir, db := headerStoresDir(t)
	params := chaincfg.SimNetParams
	blocks, err := headerfs.NewBlockHeaderStore(dir, db, &params)
	if err != nil {
		t.Fatal(err)
	}
	regular, err := headerfs.NewFilterHeaderStore(dir, db, headerfs.RegularFilter, &params, nil)
	if err != nil {
		t.Fatal(err)
	}
	script, err := headerfs.NewFilterHeaderStore(dir, db, headerfs.ScriptFilter, &params, nil)
	if err != nil {
		t.Fatal(err)
	}
	writeTestChain(t, blocks, 10, map[*headerfs.FilterHeaderStore]uint32{regular: 10, script: 8})
	want, err := script.FetchHeaderByHeight(5)
	if err != nil {
		t.Fatal(err)
	}
	if err := script.Close(); err != nil {
		t.Fatal(err)
	}

	cs := &ChainService{
		chainParams:      params,
		BlockHeaders:     blocks,
		RegFilterHeaders: regular,
		filterHeaders:    regular,
		filterType:       wire.GCSFilterRegular,
		dataDir:          dir,
		db:               db,
	}
	bm, err := newBlockManager(cs, nil)
	if err != nil {
		t.Fatal(err)
	}
	cs.blockManager = bm
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-bm.Notifications():
			case <-done:
				return
			}
		}
	}()
	if _, err := cs.rollBackToHeight(5); err != nil {
		t.Fatal(err)
	}

	script, err = headerfs.NewFilterHeaderStore(dir, db, headerfs.ScriptFilter, &params, nil)
	if err != nil {
		t.Fatalf("the script filter headers don't open after the reorg: %v", err)
	}
	defer func() { _ = script.Close() }()
	tip, height, err := script.ChainTip()
	if err != nil || height != 5 || *tip != *want {
		t.Fatalf("script filter tip %v at height %d, %v; want %v at 5", tip, height, err, want)
	}
}

// TestRollBackRemovesBrokenOtherFilterHeaders checks that when the filter
// headers of the type a service does not sync cannot be opened or fail to roll
// back during a reorg, their flat file is removed, the rollback still finishes
// for the active store and block headers, and the inactive store can reopen
// from genesis.
func TestRollBackRemovesBrokenOtherFilterHeaders(t *testing.T) {
	newService := func(t *testing.T, dir string, db walletdb.DB,
		params *chaincfg.Params, blocks headerfs.BlockHeaderStore,
		regular *headerfs.FilterHeaderStore) *ChainService {

		t.Helper()
		cs := &ChainService{
			chainParams:      *params,
			BlockHeaders:     blocks,
			RegFilterHeaders: regular,
			filterHeaders:    regular,
			filterType:       wire.GCSFilterRegular,
			dataDir:          dir,
			db:               db,
		}
		bm, err := newBlockManager(cs, nil)
		if err != nil {
			t.Fatal(err)
		}
		cs.blockManager = bm
		done := make(chan struct{})
		t.Cleanup(func() { close(done) })
		go func() {
			for {
				select {
				case <-bm.Notifications():
				case <-done:
					return
				}
			}
		}()
		return cs
	}

	t.Run("cannot open inactive store", func(t *testing.T) {
		dir, db := headerStoresDir(t)
		params := chaincfg.SimNetParams
		blocks, err := headerfs.NewBlockHeaderStore(dir, db, &params)
		if err != nil {
			t.Fatal(err)
		}
		regular, err := headerfs.NewFilterHeaderStore(dir, db, headerfs.RegularFilter, &params, nil)
		if err != nil {
			t.Fatal(err)
		}
		script, err := headerfs.NewFilterHeaderStore(dir, db, headerfs.ScriptFilter, &params, nil)
		if err != nil {
			t.Fatal(err)
		}
		writeTestChain(t, blocks, 10, map[*headerfs.FilterHeaderStore]uint32{regular: 10, script: 10})
		if err := script.Close(); err != nil {
			t.Fatal(err)
		}
		// Roll back block headers and regular headers without touching
		// the inactive script header store so its tip leaves the index
		// before rollBackToHeight runs.
		for h := uint32(10); h > 8; h-- {
			hdr, err := blocks.FetchHeaderByHeight(h)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := regular.RollbackLastBlock(&hdr.PrevBlock); err != nil {
				t.Fatal(err)
			}
			if _, err := blocks.RollbackLastBlock(); err != nil {
				t.Fatal(err)
			}
		}

		cs := newService(t, dir, db, &params, blocks, regular)
		if _, err := cs.rollBackToHeight(5); err != nil {
			t.Fatalf("rollBackToHeight failed: %v", err)
		}
		if _, height, err := blocks.ChainTip(); err != nil || height != 5 {
			t.Fatalf("block tip height=%d err=%v, want 5", height, err)
		}
		if _, height, err := regular.ChainTip(); err != nil || height != 5 {
			t.Fatalf("regular filter tip height=%d err=%v, want 5", height, err)
		}
		exists, err := headerfs.FilterHeaderStoreExists(dir, headerfs.ScriptFilter)
		if err != nil || exists {
			t.Fatalf("script filter headers still exist=%v err=%v", exists, err)
		}
		script, err = headerfs.NewFilterHeaderStore(dir, db, headerfs.ScriptFilter, &params, nil)
		if err != nil {
			t.Fatalf("reopening script filter headers failed: %v", err)
		}
		defer func() { _ = script.Close() }()
		if _, height, err := script.ChainTip(); err != nil || height != 0 {
			t.Fatalf("reopened script filter tip height=%d err=%v, want 0", height, err)
		}
	})

	t.Run("inactive store rollback fails", func(t *testing.T) {
		dir, db := headerStoresDir(t)
		params := chaincfg.SimNetParams
		blocks, err := headerfs.NewBlockHeaderStore(dir, db, &params)
		if err != nil {
			t.Fatal(err)
		}
		regular, err := headerfs.NewFilterHeaderStore(dir, db, headerfs.RegularFilter, &params, nil)
		if err != nil {
			t.Fatal(err)
		}
		script, err := headerfs.NewFilterHeaderStore(dir, db, headerfs.ScriptFilter, &params, nil)
		if err != nil {
			t.Fatal(err)
		}
		writeTestChain(t, blocks, 10, map[*headerfs.FilterHeaderStore]uint32{regular: 10, script: 8})
		if err := script.Close(); err != nil {
			t.Fatal(err)
		}
		// Truncate script_filter_headers.bin to genesis so the store
		// still opens at its index tip (height 8) while
		// RollbackLastBlock fails trying to read height 7.
		if err := os.Truncate(filepath.Join(dir, "script_filter_headers.bin"), 32); err != nil {
			t.Fatal(err)
		}

		cs := newService(t, dir, db, &params, blocks, regular)
		if _, err := cs.rollBackToHeight(5); err != nil {
			t.Fatalf("rollBackToHeight failed: %v", err)
		}
		if _, height, err := blocks.ChainTip(); err != nil || height != 5 {
			t.Fatalf("block tip height=%d err=%v, want 5", height, err)
		}
		if _, height, err := regular.ChainTip(); err != nil || height != 5 {
			t.Fatalf("regular filter tip height=%d err=%v, want 5", height, err)
		}
		exists, err := headerfs.FilterHeaderStoreExists(dir, headerfs.ScriptFilter)
		if err != nil || exists {
			t.Fatalf("script filter headers still exist=%v err=%v", exists, err)
		}
		script, err = headerfs.NewFilterHeaderStore(dir, db, headerfs.ScriptFilter, &params, nil)
		if err != nil {
			t.Fatalf("reopening script filter headers failed: %v", err)
		}
		defer func() { _ = script.Close() }()
		if _, height, err := script.ChainTip(); err != nil || height != 0 {
			t.Fatalf("reopened script filter tip height=%d err=%v, want 0", height, err)
		}
	})
}

// openFilesInDir returns the open file descriptors pointing inside dir, or
// false where /proc/self/fd is unavailable.
func openFilesInDir(dir string) ([]string, bool) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return nil, false
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		resolved = filepath.Clean(dir)
	}
	prefix := resolved + string(filepath.Separator)
	var files []string
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", entry.Name()))
		if err != nil {
			continue
		}
		if strings.HasPrefix(target, prefix) {
			files = append(files, target)
		}
	}
	return files, true
}

// TestNewChainServiceClosesFiles checks that NewChainService closes the
// header files it opened when it fails: when the filter type is unknown,
// after the block headers were opened, when the block headers have no index,
// and when the filter headers' tip is not in the index, as a reorg left it
// before their rollback was fixed.
// Where the open files can't be counted, as on Windows, the files must be
// removable, which an open file isn't there.
func TestNewChainServiceClosesFiles(t *testing.T) {
	params := chaincfg.SimNetParams
	for name, prepare := range map[string]func(t *testing.T, dir string, db walletdb.DB) wire.FilterType{
		"an unknown filter type": func(*testing.T, string, walletdb.DB) wire.FilterType {
			return wire.FilterType(9)
		},
		"block headers without an index": func(t *testing.T, dir string, _ walletdb.DB) wire.FilterType {
			header := make([]byte, 80)
			if err := os.WriteFile(filepath.Join(dir, "block_headers.bin"), header, 0644); err != nil {
				t.Fatal(err)
			}
			return wire.GCSFilterScripts
		},
		"filter headers whose tip left the index": func(t *testing.T, dir string, db walletdb.DB) wire.FilterType {
			blocks, err := headerfs.NewBlockHeaderStore(dir, db, &params)
			if err != nil {
				t.Fatal(err)
			}
			script, err := headerfs.NewFilterHeaderStore(dir, db, headerfs.ScriptFilter, &params, nil)
			if err != nil {
				t.Fatal(err)
			}
			writeTestChain(t, blocks, 5, map[*headerfs.FilterHeaderStore]uint32{script: 5})
			for i := 0; i < 2; i++ {
				if _, err := blocks.RollbackLastBlock(); err != nil {
					t.Fatal(err)
				}
			}
			_ = blocks.(interface{ Close() error }).Close()
			_ = script.Close()
			return wire.GCSFilterScripts
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir, db := headerStoresDir(t)
			fType := prepare(t, dir, db)
			before, ok := openFilesInDir(dir)
			_, err := NewChainService(Config{
				DataDir:     dir,
				Database:    db,
				ChainParams: params,
				FilterType:  fType,
			})
			if err == nil {
				t.Fatal("the service was made")
			}
			if ok {
				after, afterOK := openFilesInDir(dir)
				if afterOK && len(after) != len(before) {
					t.Fatalf("%d files open in %s after a failed start (%v), %d before (%v)",
						len(after), dir, after, len(before), before)
				}
				return
			}
			for _, file := range []string{"block_headers.bin", "script_filter_headers.bin"} {
				err := os.Remove(filepath.Join(dir, file))
				if err != nil && !os.IsNotExist(err) {
					t.Errorf("%s stays open: %v", file, err)
				}
			}
		})
	}
}
