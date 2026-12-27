package neutrino

import (
	"errors"
	"testing"
	"time"

	"github.com/gcash/bchd/blockchain"
	"github.com/gcash/bchd/chaincfg"
	"github.com/gcash/bchd/chaincfg/chainhash"
	"github.com/gcash/bchd/peer"
	"github.com/gcash/bchd/wire"
	"github.com/gcash/neutrino/headerlist"
)

// headersAt returns a chain of headers on the simulation network with the passed
// times, in minutes from start, and proofs of work.
func headersAt(t *testing.T, prev chainhash.Hash, start time.Time,
	minutes ...int) []*wire.BlockHeader {

	t.Helper()
	headers := make([]*wire.BlockHeader, 0, len(minutes))
	for i, m := range minutes {
		header := mineTestHeader(t, prev,
			start.Add(time.Duration(m)*time.Minute), uint32(i))
		headers = append(headers, header)
		prev = header.BlockHash()
	}
	return headers
}

// TestHeaderAfterMedianTime checks that a header must be later than the median
// time of the 11 before it, on the chain and on a branch of it, and can be
// earlier than the one right before it.
func TestHeaderAfterMedianTime(t *testing.T) {
	t.Parallel()

	bm, _, _, cleanUp, err := setupBlockManager()
	if err != nil {
		t.Fatalf("unable to set up block manager: %v", err)
	}
	defer cleanUp()

	start := time.Unix(1700000000, 0)
	now := start.Add(24 * time.Hour)
	// The median of the last 11 is 50 minutes.
	chain := headersAt(t, bm.headerList.Back().Header.BlockHash(), start,
		0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100)

	for _, reorg := range []bool{false, true} {
		list := bm.headerList
		if reorg {
			list = bm.reorgList
			list.PushBack(*bm.headerList.Front())
		}
		for i, header := range chain {
			if err := bm.checkHeaderSanity(header, now, reorg); err != nil {
				t.Fatalf("reorg %v: header %d: %v", reorg, i+1, err)
			}
			list.PushBack(headerlist.Node{
				Header: *header, Height: int32(i + 1),
			})
		}
		tip := chain[len(chain)-1].BlockHash()
		for _, test := range []struct {
			minutes int
			valid   bool
		}{{49, false}, {50, false}, {51, true}, {110, true}} {
			header := headersAt(t, tip, start, test.minutes)[0]
			err := bm.checkHeaderSanity(header, now, reorg)
			if (err == nil) != test.valid {
				t.Errorf("reorg %v: header at %d minutes: %v, want "+
					"valid %v", reorg, test.minutes, err, test.valid)
			}
		}
	}
}

// setClock is a time source whose clock the test sets.
type setClock struct{ now time.Time }

func (c *setClock) AdjustedTime() time.Time         { return c.now }
func (c *setClock) AddTimeSample(string, time.Time) {}
func (c *setClock) Offset() time.Duration           { return 0 }

// headersTest is a block manager with a clock the test sets, that peers send
// headers to.
type headersTest struct {
	*testing.T
	bm    *blockManager
	clock *setClock
}

func newHeadersTest(t *testing.T, now time.Time) *headersTest {
	bm, _, _, cleanUp, err := setupBlockManager()
	if err != nil {
		t.Fatalf("unable to set up block manager: %v", err)
	}
	clock := &setClock{now}
	bm.server.blockManager = bm
	bm.server.timeSource = clock
	bm.server.mempool = NewMempool()

	// Take the notifications of blocks that a reorg disconnects.
	quit, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-bm.blockNtfnChan:
			case <-quit:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(quit)
		<-done
		cleanUp()
	})
	return &headersTest{T: t, bm: bm, clock: clock}
}

// send has a new peer send the headers, checks that they leave the chain ending
// with tip at the height, and returns whether the peer was disconnected.
func (h *headersTest) send(headers []*wire.BlockHeader, tip *wire.BlockHeader,
	height uint32) bool {

	h.Helper()
	sp := newServerPeer(h.bm.server, false)
	var err error
	sp.Peer, err = peer.NewOutboundPeer(newPeerConfig(sp), "127.0.0.1:18555")
	if err != nil {
		h.Fatal(err)
	}
	msg := wire.NewMsgHeaders()
	for _, header := range headers {
		if err := msg.AddBlockHeader(header); err != nil {
			h.Fatal(err)
		}
	}
	h.bm.handleHeadersMsg(&headersMsg{headers: msg, peer: sp})

	stored, storedHeight, err := h.bm.server.BlockHeaders.ChainTip()
	if err != nil {
		h.Fatal(err)
	}
	if stored.BlockHash() != tip.BlockHash() || storedHeight != height {
		h.Fatalf("tip %v at %d, want %v at %d", stored.BlockHash(),
			storedHeight, tip.BlockHash(), height)
	}
	if h.bm.headerTipHash != tip.BlockHash() || h.bm.headerTip != height {
		h.Fatalf("block manager has tip %v at %d, want %v at %d",
			h.bm.headerTipHash, h.bm.headerTip, tip.BlockHash(), height)
	}

	disconnected := make(chan struct{})
	go func() {
		sp.WaitForDisconnect()
		close(disconnected)
	}()
	select {
	case <-disconnected:
		return true
	case <-time.After(50 * time.Millisecond):
		sp.Disconnect()
		return false
	}
}

// TestHeaderTooNew checks that a header too far ahead of our clock doesn't cost the
// peer that sent it its connection, that the headers before it are kept, and that
// it's taken once our clock allows it.
func TestHeaderTooNew(t *testing.T) {
	t.Parallel()

	start := time.Unix(1700000000, 0)
	h := newHeadersTest(t, start.Add(10*time.Minute))
	genesis := &h.bm.headerList.Back().Header
	chain := headersAt(t, genesis.BlockHash(), start, 0, 10, 300, 310)

	if h.send(chain, chain[1], 2) {
		t.Error("a header too new disconnected the peer")
	}
	if h.send(chain[2:], chain[1], 2) {
		t.Error("a header too new disconnected the peer that sent only it")
	}

	// One that breaks another rule too does.
	bad := *chain[2]
	bad.Bits++
	if !h.send([]*wire.BlockHeader{&bad}, chain[1], 2) {
		t.Error("a header with the wrong difficulty kept its peer")
	}

	h.clock.now = start.Add(5 * time.Hour)
	if h.send(chain[2:], chain[3], 4) {
		t.Error("the headers disconnected the peer once they weren't too new")
	}
}

// TestReorgHeaderTooNew checks that a branch whose headers are partly too new
// counts up to the first of those, and that its peer isn't disconnected for sending
// one that has less work so far.
func TestReorgHeaderTooNew(t *testing.T) {
	t.Parallel()

	start := time.Unix(1700000000, 0)
	h := newHeadersTest(t, start.Add(10*time.Minute))
	genesis := h.bm.headerList.Back().Header.BlockHash()
	known := headersAt(t, genesis, start, 0, 10)
	h.send(known, known[1], 2)

	less := headersAt(t, genesis, start, 1, 300, 310)
	if h.send(less, known[1], 2) {
		t.Error("a branch with too new headers disconnected its peer")
	}
	more := headersAt(t, genesis, start, 2, 3, 4, 300)
	if h.send(more, more[2], 3) {
		t.Error("a branch that ends with a too new header disconnected its peer")
	}

	// A branch with less work and nothing too new still does.
	if !h.send(headersAt(t, genesis, start, 5), more[2], 3) {
		t.Error("a branch with less work kept its peer")
	}
}

// TestHeaderTimeLimit checks how far ahead of our clock a header's time may be: 2
// hours, and 12 minutes once 1-minute blocks are active, which is told by the
// median time of the blocks before it.
func TestHeaderTimeLimit(t *testing.T) {
	t.Parallel()

	start := time.Unix(1700000000, 0)
	for _, test := range []struct {
		name       string
		activation time.Time
		limit      time.Duration
	}{
		{"before", start.Add(51 * time.Minute), 2 * time.Hour},
		{"after", start.Add(50 * time.Minute), 12 * time.Minute},
	} {
		h := newHeadersTest(t, start.Add(100*time.Minute))
		h.bm.server.chainParams.Upgrade2027ActivationTime = uint64(test.activation.Unix())
		// The median of the last 11 is 50 minutes.
		chain := headersAt(t, h.bm.headerList.Back().Header.BlockHash(),
			start, 0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100)
		h.send(chain, chain[10], 11)

		tip := chain[10].BlockHash()
		for _, over := range []time.Duration{0, time.Second} {
			header := mineTestHeader(t, tip,
				h.clock.now.Add(test.limit+over), 1)
			err := h.bm.checkHeaderSanity(header, h.clock.now, false)
			if errors.Is(err, errHeaderTooNew) != (over > 0) {
				t.Errorf("%s: %v past %v: %v", test.name, over,
					test.limit, err)
			}
		}
	}
}

// TestPrevTestNetDifficulty checks that the difficulty of a block that can't have
// the minimum one of the test networks is that of the last block without it, however
// many blocks with it follow that one.
func TestPrevTestNetDifficulty(t *testing.T) {
	t.Parallel()

	bm, _, _, cleanUp, err := setupBlockManager()
	if err != nil {
		t.Fatalf("unable to set up block manager: %v", err)
	}
	defer cleanUp()

	minBits := bm.server.chainParams.PowLimitBits
	const bits = 0x1c123456
	for minBlocks := 0; minBlocks < 4; minBlocks++ {
		// The first block is right after a retarget one.
		first := bm.blocksPerRetarget + 1
		_ = bm.headerList.ResetHeaderState(headerlist.Node{
			Header: wire.BlockHeader{Bits: bits}, Height: first,
		}, nil)
		for i := 1; i <= minBlocks; i++ {
			bm.headerList.PushBack(headerlist.Node{
				Header: wire.BlockHeader{Bits: minBits},
				Height: first + int32(i),
			})
		}
		got, err := bm.findPrevTestNetDifficulty(bm.headerList)
		if err != nil {
			t.Fatal(err)
		}
		if got != bits {
			t.Errorf("after %d blocks with the minimum difficulty: "+
				"%08x, want %08x", minBlocks, got, bits)
		}
	}
}

// TestHeaderDifficulty checks that a header must state the difficulty required of it,
// not an easier or a harder one, even if its hash has the work for it.
func TestHeaderDifficulty(t *testing.T) {
	t.Parallel()

	bm, _, _, cleanUp, err := setupBlockManager()
	if err != nil {
		t.Fatalf("unable to set up block manager: %v", err)
	}
	defer cleanUp()

	start := time.Unix(1700000000, 0)
	genesis := bm.headerList.Back().Header
	for _, bits := range []uint32{genesis.Bits - 1, genesis.Bits, genesis.Bits + 1} {
		header := *headersAt(t, genesis.BlockHash(), start, 0)[0]
		header.Bits = bits
		target := blockchain.CompactToBig(genesis.Bits - 1)
		for {
			hash := header.BlockHash()
			if blockchain.HashToBig(&hash).Cmp(target) <= 0 {
				break
			}
			header.Nonce++
		}
		err := bm.checkHeaderSanity(&header, start, false)
		if (err == nil) != (bits == genesis.Bits) {
			t.Errorf("difficulty %08x where %08x is required: %v", bits,
				genesis.Bits, err)
		}
	}
}

// TestKnownHeadersKeepTip checks that headers we already have, as every peer but the
// first sends for a new block, leave the block manager's tip as it is.
func TestKnownHeadersKeepTip(t *testing.T) {
	t.Parallel()

	start := time.Unix(1700000000, 0)
	h := newHeadersTest(t, start.Add(time.Hour))
	genesis := h.bm.headerList.Back().Header.BlockHash()
	chain := headersAt(t, genesis, start, 0, 10, 20)
	for _, headers := range [][]*wire.BlockHeader{chain, chain[2:], chain[:2]} {
		if h.send(headers, chain[2], 3) {
			t.Error("known headers disconnected their peer")
		}
	}
}

// TestOneHeaderReorg checks that the block manager has the new tip after a reorg to a
// branch of a single header, which has more work than the one it replaces when that
// one has the minimum difficulty of the test networks.
func TestOneHeaderReorg(t *testing.T) {
	t.Parallel()

	start := chaincfg.SimNetParams.GenesisBlock.Header.Timestamp
	h := newHeadersTest(t, start.Add(time.Hour))
	params := &h.bm.server.chainParams
	params.NoDifficultyAdjustment = false
	params.PowLimitBits = 0x2100ffff
	genesis := h.bm.headerList.Back().Header.BlockHash()

	easy := headersAt(t, genesis, start, 60)[0]
	easy.Bits = params.PowLimitBits
	h.send([]*wire.BlockHeader{easy}, easy, 1)

	hard := headersAt(t, genesis, start, 1)
	if h.send(hard, hard[0], 1) {
		t.Error("a branch with more work disconnected its peer")
	}
}
