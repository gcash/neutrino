package neutrino

import (
	"bytes"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gcash/bchd/chaincfg"
	"github.com/gcash/bchd/wire"
	"github.com/gcash/neutrino/headerlist"
)

// chipnetHeight is the height of the first header of chipnetHeaders, and
// chipnetActivation that of chipnet's activation block of the 2027 upgrade.
const (
	chipnetHeight     = 332430
	chipnetActivation = 332450
)

// chipnetHeaders returns chipnet's headers around the activation of 1-minute
// blocks, from bchd's test data.
func chipnetHeaders(t *testing.T) []wire.BlockHeader {
	t.Helper()
	data, err := os.ReadFile("testdata/chipnet_headers_332430_332470.txt")
	if err != nil {
		t.Fatal(err)
	}
	var headers []wire.BlockHeader
	for _, line := range strings.Split(string(data), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		raw, err := hex.DecodeString(line)
		if err != nil {
			t.Fatal(err)
		}
		var header wire.BlockHeader
		if err := header.Deserialize(bytes.NewReader(raw)); err != nil {
			t.Fatal(err)
		}
		headers = append(headers, header)
	}
	if len(headers) != 41 {
		t.Fatalf("%d headers, want 41", len(headers))
	}
	return headers
}

// timedStore is a header store that has the headers from a height on, and headers
// from long before the upgrade below it.
type timedStore struct {
	*mockBlockHeaderStore
	first   uint32
	fetches int
}

func (s *timedStore) FetchHeaderByHeight(height uint32) (*wire.BlockHeader, error) {
	s.fetches++
	if height < s.first {
		return &wire.BlockHeader{
			Timestamp: time.Unix(1600000000+int64(height), 0),
		}, nil
	}
	return s.mockBlockHeaderStore.FetchHeaderByHeight(height)
}

// TestChipnetActivationHeaders checks that chipnet's headers around the activation
// of 1-minute blocks have the difficulty we require, the first ones after it
// included, and that a header with the difficulty 10-minute blocks would have
// is refused after it.
func TestChipnetActivationHeaders(t *testing.T) {
	t.Parallel()

	headers := chipnetHeaders(t)
	limit := headers[len(headers)-1].Timestamp.Add(time.Hour)
	list := headerlist.NewBoundedMemoryChain(100)
	bm := &blockManager{
		server:     &ChainService{chainParams: chaincfg.ChipNetParams},
		headerList: list,
	}
	for i := range headers {
		height := int32(chipnetHeight + i)

		// The median time takes 11 headers.
		if i >= 11 {
			err := bm.checkHeaderSanity(&headers[i], limit, false)
			if err != nil {
				t.Fatalf("header %d: %v", height, err)
			}
			bits, err := bm.calcNextRequiredDifficulty(
				headers[i].Timestamp, false)
			if err != nil || bits != headers[i].Bits {
				t.Fatalf("header %d: required bits %08x, %v, want "+
					"%08x", height, bits, err, headers[i].Bits)
			}
		}
		if height == chipnetActivation+2 {
			// A minute and a half after its parent, a block has no
			// minimum difficulty, though it does after two minutes.
			parent := headers[i-1].Timestamp
			for seconds, minimum := range map[time.Duration]bool{
				90: false, 120: false, 121: true,
			} {
				bits, err := bm.calcNextRequiredDifficulty(
					parent.Add(seconds*time.Second), false)
				if err != nil {
					t.Fatal(err)
				}
				if (bits == chaincfg.ChipNetParams.PowLimitBits) != minimum {
					t.Errorf("bits %08x after %d seconds", bits, seconds)
				}
			}
		}
		list.PushBack(headerlist.Node{Header: headers[i], Height: height})
	}
	if bm.upgrade2027Height != chipnetActivation {
		t.Errorf("activation at %d, want %d", bm.upgrade2027Height,
			chipnetActivation)
	}
}

// TestFindUpgrade2027Activation checks that the activation block is found wherever
// it is: in the list, in the store before the list, and where they meet.
func TestFindUpgrade2027Activation(t *testing.T) {
	t.Parallel()

	headers := chipnetHeaders(t)
	for start := 0; start < len(headers)-11; start++ {
		store := &timedStore{
			mockBlockHeaderStore: newMockBlockHeaderStore(),
			first:                chipnetHeight,
		}
		for i, header := range headers {
			store.heights[uint32(chipnetHeight+i)] = header
		}
		bm := &blockManager{server: &ChainService{
			chainParams:  chaincfg.ChipNetParams,
			BlockHeaders: store,
		}}
		list := headerlist.NewBoundedMemoryChain(100)
		for i := start; i < len(headers); i++ {
			list.PushBack(headerlist.Node{
				Header: headers[i], Height: int32(chipnetHeight + i),
			})
		}
		schedule, err := bm.upgrade2027Schedule(list.Back())
		if err != nil {
			t.Fatalf("list from %d: %v", chipnetHeight+start, err)
		}
		height, active := schedule.Active()
		if !active || height != chipnetActivation {
			t.Fatalf("list from %d: activation at %d, %v, want %d",
				chipnetHeight+start, height, active, chipnetActivation)
		}

		// The same header, and the one after it, need no search.
		store.fetches = 0
		next := list.PushBack(headerlist.Node{
			Header: wire.BlockHeader{
				PrevBlock: headers[len(headers)-1].BlockHash(),
				Timestamp: headers[len(headers)-1].Timestamp,
			},
			Height: chipnetHeight + 41,
		})
		if _, err := bm.upgrade2027Schedule(next); err != nil {
			t.Fatal(err)
		}
		if store.fetches != 0 {
			t.Fatalf("%d headers read for the next one", store.fetches)
		}
	}
}

// TestUpgrade2027Branches checks that each branch has the activation block of its
// own when they part before it, and that asking about one and then the other
// doesn't mix them up.
func TestUpgrade2027Branches(t *testing.T) {
	t.Parallel()

	const activation = 1000000
	bm := &blockManager{server: &ChainService{
		chainParams: chaincfg.Params{Upgrade2027ActivationTime: activation},
	}}
	// Each branch has 12 headers in common, then 20 of its own, which come
	// at different paces.
	branch := func(interval int64) *headerlist.BoundedMemoryChain {
		list := headerlist.NewBoundedMemoryChain(100)
		header := wire.BlockHeader{Timestamp: time.Unix(activation-13*600, 0)}
		for height := int32(0); height < 32; height++ {
			list.PushBack(headerlist.Node{Header: header, Height: height})
			step := int64(600)
			if height >= 11 {
				step = interval
			}
			header = wire.BlockHeader{
				PrevBlock: header.BlockHash(),
				Timestamp: header.Timestamp.Add(time.Duration(step) * time.Second),
			}
		}
		return list
	}
	// Block 11 is 1200 seconds before the activation time, and a median time
	// is that of the block 5 before.
	branches := map[int32]*headerlist.BoundedMemoryChain{
		18: branch(600), // Block 13 is on time.
		20: branch(300), // Block 15 is.
		17: branch(1200),
	}
	for range 2 {
		for want, list := range branches {
			schedule, err := bm.upgrade2027Schedule(list.Back())
			if err != nil {
				t.Fatal(err)
			}
			if height, active := schedule.Active(); !active || height != want {
				t.Errorf("activation at %d, %v, want %d", height, active, want)
			}
		}
	}
}
