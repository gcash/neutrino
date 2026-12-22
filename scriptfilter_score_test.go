package neutrino

import (
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/gcash/bchd/chaincfg"
	"github.com/gcash/bchd/chaincfg/chainhash"
	"github.com/gcash/bchd/integration/rpctest"
	"github.com/gcash/bchd/txscript"
	"github.com/gcash/bchd/wire"
	"github.com/gcash/bchwallet/walletdb"
)

// setMirrorScore sets the persistent and transient parts of m directly.  A
// mirror counts a request only when the result still fits, so a test that
// needs a score to start high, and to stay there, writes the persistent part
// here.  That part does not decay.
func setMirrorScore(m *banScoreMirror, persistent, transient uint32) {
	m.score.Increase(persistent, transient)
}

// TestTakeBanScore checks that a request is counted toward the ban score a
// peer keeps for us while the score has room for it, that one the score has
// no room for waits, and that the wait ends when the score decays, the peer
// leaves, or we shut down.
func TestTakeBanScore(t *testing.T) {
	const tick = 10 * time.Millisecond
	here := func() bool { return false }
	never := make(chan struct{})

	// A fresh score takes requests at once and counts each.  What is
	// counted decays, a little within a second, so one may be gone again.
	var fresh banScoreMirror
	for i := 0; i < 5; i++ {
		if takeBanScore(&fresh, 1, 0, tick, here, never) != nil {
			t.Fatalf("a fresh score did not take request %d", i+1)
		}
	}
	if got := fresh.Int(); got != 4 && got != 5 {
		t.Fatalf("score %d after five requests, want 5, or 4 a second later", got)
	}

	// The last request the score has room for is taken.  The persistent
	// part of a score doesn't decay, so the scores below stay as they are.
	var last banScoreMirror
	setMirrorScore(&last, maxMempoolBanScore-1, 0)
	if takeBanScore(&last, 1, 0, tick, here, never) != nil {
		t.Fatal("the last request the score has room for was not taken")
	}

	// Room held for later counts too, whether the request waits for it or
	// another one would use it, until it is released.
	var holds banScoreMirror
	setMirrorScore(&holds, maxMempoolBanScore-6, 0)
	if takeBanScore(&holds, 1, 5, tick, here, never) != nil {
		t.Fatal("a request and the room it holds were not taken")
	}
	stopped := make(chan struct{})
	close(stopped)
	for _, hold := range []uint32{0, 1} {
		if takeBanScore(&holds, 1, hold, tick, here, stopped) == nil {
			t.Fatal("a request used the room another holds")
		}
	}
	holds.release(5)
	if takeBanScore(&holds, 1, 4, tick, here, stopped) != nil {
		t.Fatal("room released was not free")
	}

	// A request the score has no room for waits, and gives up when we
	// shut down, without counting.
	var full banScoreMirror
	setMirrorScore(&full, maxMempoolBanScore, 0)
	quit := make(chan struct{})
	result := make(chan error, 1)
	go func() { result <- takeBanScore(&full, 1, 0, tick, here, quit) }()
	select {
	case <-result:
		t.Fatal("a request the score has no room for did not wait")
	case <-time.After(20 * tick):
	}
	close(quit)
	select {
	case err := <-result:
		if !errors.Is(err, ErrShuttingDown) {
			t.Fatalf("a request ended with %v as we shut down", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a waiting request did not end when we shut down")
	}
	if got := full.Int(); got != maxMempoolBanScore {
		t.Fatalf("score %d after a request that was not taken, want %d", got,
			maxMempoolBanScore)
	}

	// It gives up when the peer has left, even with room in the score.
	var left banScoreMirror
	gone := func() bool { return true }
	if err := takeBanScore(&left, 1, 0, tick, gone, never); !errors.Is(err, errNoAnswer) {
		t.Fatalf("a request to a peer that left ended with %v", err)
	}
	if got := left.Int(); got != 0 {
		t.Fatalf("score %d after a request to a peer that left, want 0", got)
	}

	// A score that decays makes room: the transient part halves every
	// minute, counted in whole seconds, so the next second is enough here.
	var decaying banScoreMirror
	setMirrorScore(&decaying, 0, maxMempoolBanScore)
	go func() { result <- takeBanScore(&decaying, 1, 0, tick, here, never) }()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("a request was not taken once the score decayed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a request still waited after the score decayed")
	}
	if got := decaying.Int(); got > maxMempoolBanScore {
		t.Fatalf("score %d is over the %d we allow", got, maxMempoolBanScore)
	}
}

// TestScriptTreeRequestsCount checks, against a node, that the ban score we
// mirror for it counts what it adds for each proof and each range of leaves we
// ask it for: when it rebuilds the leaves of the block each time, and when the
// proof is of an output spent from another block.
func TestScriptTreeRequestsCount(t *testing.T) {
	node, err := rpctest.New(&chaincfg.SimNetParams, nil, nil)
	if err != nil {
		t.Fatalf("unable to create harness: %v", err)
	}
	defer func() { _ = node.TearDown() }()
	if err := node.SetUp(true, 1); err != nil {
		t.Fatalf("unable to set up harness: %v", err)
	}

	// A payment, so that the best block spends an output of another one.
	payTo, err := txscript.NewScriptBuilder().AddOp(txscript.OP_HASH160).
		AddData(make([]byte, 20)).AddOp(txscript.OP_EQUAL).Script()
	if err != nil {
		t.Fatalf("unable to build script: %v", err)
	}
	payment := wire.NewTxOut(100000, payTo, wire.TokenData{})
	if _, err := node.SendOutputs([]*wire.TxOut{payment}, 10); err != nil {
		t.Fatalf("unable to send payment: %v", err)
	}
	if _, err := node.Node.Generate(1); err != nil {
		t.Fatalf("unable to mine payment: %v", err)
	}
	bestHash, _, err := node.Node.GetBestBlock()
	if err != nil {
		t.Fatalf("unable to get best block: %v", err)
	}
	best, err := node.Node.GetBlockHeader(bestHash)
	if err != nil {
		t.Fatalf("unable to get best block header: %v", err)
	}

	dataDir := t.TempDir()
	db, err := walletdb.Create("bdb", filepath.Join(dataDir, "neutrino.db"), true)
	if err != nil {
		t.Fatalf("unable to create db: %v", err)
	}
	defer func() { _ = db.Close() }()
	svc, err := NewChainService(Config{
		DataDir:      dataDir,
		Database:     db,
		ChainParams:  chaincfg.SimNetParams,
		ConnectPeers: []string{node.P2PAddress()},
		FilterType:   wire.GCSFilterScripts,
	})
	if err != nil {
		t.Fatalf("unable to create ChainService: %v", err)
	}
	if err := svc.Start(); err != nil {
		t.Fatalf("unable to start ChainService: %v", err)
	}
	defer func() { _ = svc.Stop() }()

	var sp *ServerPeer
	deadline := time.Now().Add(30 * time.Second)
	for sp == nil {
		for _, peer := range svc.Peers() {
			if peer.Connected() {
				sp = peer
			}
		}
		if sp == nil {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for the node as a peer")
			}
			time.Sleep(100 * time.Millisecond)
		}
	}

	askRange := func(blockHash chainhash.Hash) *wire.MsgCFRange {
		t.Helper()
		leaves, err := svc.fetchScriptRange(
			sp.Addr(), blockHash, 0, [32]byte{}, svc.quit,
		)
		if err != nil {
			t.Fatalf("no cfrange of %v: %v", blockHash, err)
		}
		return leaves
	}
	askProof := func(index int) *wire.MsgCFProof {
		t.Helper()
		proof, err := svc.fetchScriptProof(
			sp.Addr(), *bestHash, uint32(index), svc.quit,
		)
		if err != nil {
			t.Fatalf("no cfproof of leaf %d: %v", index, err)
		}
		return proof
	}

	// The node keeps the leaves of one block, so asking about two in turn
	// has it rebuild them for each request.
	leaves := askRange(*bestHash).Leaves
	created := slices.IndexFunc(leaves, func(l wire.CFLeaf) bool { return !l.Spent() })
	spent := slices.IndexFunc(leaves, func(l wire.CFLeaf) bool { return l.Spent() })
	if created < 0 || spent < 0 {
		t.Fatalf("%d leaves without one created and one spent", len(leaves))
	}
	askRange(best.PrevBlock)
	askProof(created)
	askRange(best.PrevBlock)
	if proof := askProof(spent); proof.PrevBlockHash == *bestHash {
		t.Fatal("the output spent is of the same block")
	}

	// What is counted decays, by about one a second at this score.  The
	// node counts a request just after we do, so its score may be one more.
	const want = 5*scriptTreeBanScore + scriptTreePrevBlockBanScore
	counted := sp.mempoolScore.Int()
	if counted > want || counted <= want-scriptTreePrevBlockBanScore {
		t.Fatalf("score %d after 5 requests, want %d", counted, want)
	}
	peers, err := node.Node.GetPeerInfo()
	if err != nil || len(peers) != 1 {
		t.Fatalf("peers of the node: %v, %v", peers, err)
	}
	if kept := peers[0].BanScore; kept > int32(counted)+1 ||
		kept <= int32(want-2*scriptTreePrevBlockBanScore) {
		t.Fatalf("the node's score for us is %d, and we counted %d of %d",
			kept, counted, want)
	}

	// The room held for a proof that isn't answered is counted, as the
	// node may have read the other block.
	quit := make(chan struct{})
	time.AfterFunc(200*time.Millisecond, func() { close(quit) })
	before := sp.mempoolScore.Int()
	_, err = svc.fetchScriptProof(sp.Addr(), *bestHash, uint32(len(leaves)), quit)
	if !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("a proof of a leaf past the tree ended with %v", err)
	}
	if got := sp.mempoolScore.Int() - before; got <= scriptTreeBanScore {
		t.Fatalf("%d counted for a proof that wasn't answered", got)
	}
	if held := sp.mempoolScore.reserved; held != 0 {
		t.Fatalf("%d of the score still held", held)
	}
}
