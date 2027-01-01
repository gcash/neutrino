package neutrino

import (
	"errors"
	"maps"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gcash/bchd/chaincfg/chainhash"
	"github.com/gcash/bchd/peer"
	"github.com/gcash/bchd/txscript"
	"github.com/gcash/bchd/wire"
	"github.com/gcash/bchutil"
	"github.com/gcash/bchutil/gcs"
	"github.com/gcash/bchutil/gcs/builder"
	"github.com/gcash/neutrino/banman"
	"github.com/gcash/neutrino/pushtx"
)

// feedClock is a clock the feed tests move by hand.
type feedClock struct {
	mtx sync.Mutex
	now time.Time
}

func (c *feedClock) get() time.Time {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	return c.now
}

// add moves the clock while other goroutines may read it.
func (c *feedClock) add(d time.Duration) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	c.now = c.now.Add(d)
}

// TestMempoolFeedProves checks that a feed has to send a filter before peers
// stop announcing transactions, and that a new feed has to again.
func TestMempoolFeedProves(t *testing.T) {
	clock := &feedClock{now: intervalClock()}
	m := newMempoolIntervals(10, func() [][]byte { return nil },
		func(*bchutil.Tx) {}, clock.get)
	if !m.offer(1) || m.offer(2) {
		t.Fatal("the first peer isn't the feed, or a second one is")
	}
	if m.relayOff() {
		t.Fatal("announcements are off before the feed sent a filter")
	}
	msg, _ := intervalOf(t, 1, 1, []byte{0x53, 0x01}, 1)
	mustOnFilter(t, m, 2, msg)
	if m.relayOff() {
		t.Fatal("a filter from a peer that isn't the feed proved the feed")
	}
	mustOnFilter(t, m, 1, msg)
	if !m.relayOff() {
		t.Fatal("announcements are still on after the feed sent a filter")
	}
	if next, gone := m.feedGone(1, []int32{2}); !gone || next != 2 || m.relayOff() {
		t.Fatalf("handover to %d, %v, relay off %v", next, gone, m.relayOff())
	}
}

// TestMempoolFeedSilent checks that a feed that sends no filter while
// transactions are announced to us is replaced after mpFeedProveWait, isn't
// taken again while another peer is left, and that with none left there is
// no feed.  A quiet mempool, with nothing announced, replaces nothing.
func TestMempoolFeedSilent(t *testing.T) {
	clock := &feedClock{now: intervalClock()}
	m := newMempoolIntervals(10, func() [][]byte { return nil },
		func(*bchutil.Tx) {}, clock.get)
	m.offer(1)

	clock.add(time.Hour)
	if m.rotateDue() {
		t.Fatal("a feed was replaced while nothing was announced")
	}
	m.announcedTx(2)
	clock.add(mpFeedProveWait - time.Second)
	if m.rotateDue() {
		t.Fatal("a feed was replaced before its time to prove itself")
	}
	clock.add(time.Second)
	if id, changed := m.rotate([]int32{1, 2}); !changed || id != 2 {
		t.Fatalf("rotated to %d, %v; want 2", id, changed)
	}
	m.announcedTx(2)
	clock.add(mpFeedProveWait)
	if id, changed := m.rotate([]int32{1, 2}); !changed || id != noFeed {
		t.Fatalf("rotated to %d, %v; want no feed, as both were silent", id, changed)
	}
	if m.offer(1) || m.offer(2) {
		t.Fatal("a silent feed was taken again")
	}
	if !m.offer(3) {
		t.Fatal("a new peer wasn't taken as the feed")
	}

	// A peer that leaves is forgotten.
	m.feedGone(1, nil)
	if _, ok := m.silent[1]; ok {
		t.Fatal("a peer that left is still remembered")
	}
}

// TestMempoolFeedRotates checks that a feed that sends filters is replaced by
// another peer between two thirds and four thirds of mpFeedRotate, and is
// kept, with its intervals, when it is the only peer.
func TestMempoolFeedRotates(t *testing.T) {
	clock := &feedClock{now: intervalClock()}
	m := newMempoolIntervals(10, func() [][]byte { return nil },
		func(*bchutil.Tx) {}, clock.get)
	m.offer(1)
	msg, _ := intervalOf(t, 1, 1, []byte{0x53, 0x02}, 1)
	mustOnFilter(t, m, 1, msg)

	clock.add(mpFeedRotate * 2 / 3)
	if m.rotateDue() {
		t.Fatal("a feed was replaced too soon")
	}
	clock.add(mpFeedRotate * 2 / 3)
	if id, changed := m.rotate([]int32{1}); changed || id != noFeed {
		t.Fatalf("the only peer was replaced by %d", id)
	}
	if feed, _ := m.feed(); feed != 1 || !m.relayOff() || len(m.intervals) != 1 {
		t.Fatalf("the only feed wasn't kept as it was: feed %d", feed)
	}
	clock.add(mpFeedRotate * 4 / 3)
	if id, changed := m.rotate([]int32{1, 2}); !changed || id != 2 {
		t.Fatalf("rotated to %d, %v; want 2", id, changed)
	}
	if _, ok := m.silent[1]; ok {
		t.Fatal("a feed that served was taken as silent")
	}
}

// TestMempoolIntervalWaitScales checks that an asked run goes back to pending
// only once the wait for its size has passed since the last transactions the
// feed sent, so a large run that is still arriving isn't asked for twice.
func TestMempoolIntervalWaitScales(t *testing.T) {
	if wait := mpTxsWaitFor(10000); wait < 4*time.Minute {
		t.Fatalf("a run of 10000 transactions is waited for %v", wait)
	}
	other := []byte{0x53, 0x42}
	clock := &feedClock{now: intervalClock()}
	m := newMempoolIntervals(10, func() [][]byte { return nil },
		func(*bchutil.Tx) {}, clock.get)
	m.setFeed(1)
	var replies []*wire.MsgMpTxs
	for seq := uint32(1); seq <= 3; seq++ {
		msg, reply := intervalOf(t, seq, 1, other, seq)
		mustOnFilter(t, m, 1, msg)
		replies = append(replies, reply)
	}
	requireRun(t, m.next(allowMempoolScore), 1, 3)
	wait := mpTxsWaitFor(3)

	// The first answer arrives late, and the rest wait from it.
	clock.add(wait - time.Second)
	if err := m.onTxs(1, replies[0]); err != nil {
		t.Fatal(err)
	}
	clock.add(wait - time.Second)
	if got := m.next(allowMempoolScore); got != nil {
		t.Fatalf("asked again while answers still arrive: %v", got)
	}
	clock.add(time.Second)
	requireRun(t, m.next(allowMempoolScore), 2, 3)
}

// TestMempoolIntervalGivesUp checks that an interval asked mpTxsTries times
// without an answer is given up, and so is one the feed's newer intervals
// have pushed out of the hour a node keeps.
func TestMempoolIntervalGivesUp(t *testing.T) {
	other := []byte{0x53, 0x43}
	clock := &feedClock{now: intervalClock()}
	m := newMempoolIntervals(10, func() [][]byte { return nil },
		func(*bchutil.Tx) {}, clock.get)
	m.setFeed(1)
	msg, _ := intervalOf(t, 1, 1, other, 1)
	mustOnFilter(t, m, 1, msg)
	for try := 1; try <= mpTxsTries; try++ {
		requireRun(t, m.next(allowMempoolScore), 1, 1)
		clock.add(mpTxsWaitFor(1))
	}
	if got := m.next(allowMempoolScore); got != nil {
		t.Fatalf("asked a %d time: %v", mpTxsTries+1, got)
	}

	// Interval 2 waits for the score; then interval 721 arrives.
	second, _ := intervalOf(t, 2, 1, other, 2)
	mustOnFilter(t, m, 1, second)
	if got := m.next(func() bool { return false }); got != nil {
		t.Fatal("asked without room in the score")
	}
	latest, _ := intervalOf(t, 2+mpIntervalsKept, 1, other, 3)
	mustOnFilter(t, m, 1, latest)
	requireRun(t, m.next(allowMempoolScore), 2+mpIntervalsKept, 2+mpIntervalsKept)
}

// TestMempoolIntervalTxIDs checks that a full transaction listed with another
// ID than its own is refused, even when the IDs give the announced hash.
func TestMempoolIntervalTxIDs(t *testing.T) {
	other := []byte{0x53, 0x44}
	var delivered int
	m := newMempoolIntervals(10, func() [][]byte { return nil },
		func(*bchutil.Tx) { delivered++ }, intervalClock)
	m.setFeed(1)
	msg, reply := intervalOf(t, 1, 2, other, 1)
	mustOnFilter(t, m, 1, msg)
	requireRun(t, m.next(allowMempoolScore), 1, 1)
	swapped := *reply
	swapped.Txs = slices.Clone(reply.Txs)
	swapped.Txs[0].Tx = intervalTx(other, 99)
	if err := m.onTxs(1, &swapped); !errors.Is(err, errMpTxs) || delivered != 0 {
		t.Fatalf("another transaction under a listed ID: %v, %d delivered", err, delivered)
	}
	if err := m.onTxs(1, reply); err != nil || delivered != 2 {
		t.Fatalf("the true answer: %v, %d delivered", err, delivered)
	}
}

// TestMempoolIntervalNoMatch checks that an interval fetched because its
// filter matched, whose transactions hold no key that did, is reported, and
// that one that holds something, a small one, and one whose transactions
// are only IDs are told apart.
func TestMempoolIntervalNoMatch(t *testing.T) {
	watched := []byte{0x52, 0x45}
	key := builder.ScriptKey(watched)
	for _, test := range []struct {
		name    string
		n       int
		ours    bool
		idsOnly bool
		want    error
	}{
		{"a match that holds ours", 12, true, false, nil},
		{"a match that holds nothing of ours", 12, false, false, errMpTxsNoMatch},
		{"IDs of nothing of ours", 12, false, true, errMpTxsNoMatch},
		{"one of ours sent as its ID", 12, true, true, nil},
		{"a small interval", 3, false, false, nil},
	} {
		m := newMempoolIntervals(10, func() [][]byte { return [][]byte{key[:]} },
			func(*bchutil.Tx) {}, intervalClock)
		m.holds = func(_ wire.MpTx, keys map[string]struct{}) bool {
			if !maps.Equal(keys, keySet(key)) {
				t.Errorf("%s: looked for %x", test.name, keys)
			}
			return test.ours
		}
		m.setFeed(1)
		msg, reply := intervalOf(t, 1, test.n, watched, 1)
		mustOnFilter(t, m, 1, msg)
		requireRun(t, m.next(allowMempoolScore), 1, 1)
		if test.idsOnly {
			for i := range reply.Txs {
				reply.Txs[i].Tx = nil
			}
		}
		if err := m.onTxs(1, reply); !errors.Is(err, test.want) {
			t.Errorf("%s: %v, want %v", test.name, err, test.want)
		}
	}
}

// feedMempoolEntry is what the filter of a feedRemote's mempool holds.
var feedMempoolEntry = []byte{0x54, 0x01}

// feedRemote records what a remote peer of the feed tests is sent.  mempool
// receives the fee filter in force when the peer is asked for its mempool.
type feedRemote struct {
	peer       *peer.Peer
	sendFilter chan struct{}
	feeFilter  chan int64
	mempool    chan int64
	getTxs     chan *wire.MsgGetMpTxs
}

// connectFeedPeer connects an outbound peer of s to a remote peer that
// serves filters, that of its mempool too, and records the sendmpfilter,
// feefilter, mempool and getmptxs messages it gets.
func connectFeedPeer(t *testing.T, s *ChainService) (*ServerPeer, *feedRemote) {
	t.Helper()
	remote := &feedRemote{
		sendFilter: make(chan struct{}, 10),
		feeFilter:  make(chan int64, 10),
		mempool:    make(chan int64, 10),
		getTxs:     make(chan *wire.MsgGetMpTxs, 10),
	}
	filter, err := gcs.BuildGCSFilter(builder.DefaultP, builder.DefaultM,
		builder.DeriveKey(&chainhash.Hash{}), [][]byte{feedMempoolEntry})
	if err != nil {
		t.Fatal(err)
	}
	filterBytes, err := filter.NBytes()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	remotes := make(chan *peer.Peer, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		// The peer handles its messages one by one, in order.
		fee := int64(0)
		p := peer.NewInboundPeer(&peer.Config{
			ChainParams:      &s.chainParams,
			Services:         wire.SFNodeNetwork | wire.SFNodeCF | wire.SFNodeBloom,
			UserAgentName:    "/bchd",
			UserAgentVersion: "0.22.5",
			Listeners: peer.MessageListeners{
				OnSendMpFilter: func(*peer.Peer, *wire.MsgSendMpFilter) {
					remote.sendFilter <- struct{}{}
				},
				OnFeeFilter: func(_ *peer.Peer, msg *wire.MsgFeeFilter) {
					fee = msg.MinFee
					remote.feeFilter <- fee
				},
				OnGetCFMempool: func(p *peer.Peer, msg *wire.MsgGetCFMempool) {
					p.QueueMessage(wire.NewMsgCFilter(msg.FilterType,
						&chainhash.Hash{}, filterBytes), nil)
				},
				OnMemPool: func(*peer.Peer, *wire.MsgMemPool) {
					remote.mempool <- fee
				},
				OnGetMpTxs: func(_ *peer.Peer, msg *wire.MsgGetMpTxs) {
					remote.getTxs <- msg
				},
			},
			TstAllowSelfConnection: true,
		})
		p.AssociateConnection(conn)
		remotes <- p
	}()

	sp := newServerPeer(s, false)
	cfg := newPeerConfig(sp)
	cfg.NewestBlock = nil
	cfg.TstAllowSelfConnection = true
	sp.Peer, err = peer.NewOutboundPeer(cfg, ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	sp.associate(conn)
	t.Cleanup(sp.Disconnect)
	select {
	case <-s.newPeers:
	case <-time.After(10 * time.Second):
		t.Fatal("version handshake timed out")
	}
	remote.peer = <-remotes
	return sp, remote
}

// expect waits for a value on ch.
func expect[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("no %s", what)
		var none T
		return none
	}
}

// expectNone checks that nothing arrives on ch for a moment.
func expectNone[T any](t *testing.T, ch <-chan T, what string) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("unexpected %s: %v", what, v)
	case <-time.After(200 * time.Millisecond):
	}
}

// newFeedTestService returns a service on script filters with an interval
// watcher on clock.  Nothing answers its queries, so a call to Peers from the
// feed's code hangs.
func newFeedTestService(t *testing.T, clock *feedClock) (*ChainService, *recordedBans) {

	t.Helper()
	s, bans := newPeerTestService(t)
	s.filterType = wire.GCSFilterScripts
	s.mempool = NewMempool()
	s.watchMempools(10, func() bool { return false }, clock.get)
	return s, bans
}

// TestMempoolFeedOverTheWire checks the feed with peers over connections: the
// first one is asked for interval filters while peers still announce
// transactions; its first filter turns announcements off for every peer,
// with a fee filter, and has its small interval asked for; a rotation hands
// the feed to the other peer and turns announcements on again until it has
// sent a filter; the feed that disconnects is replaced by the peer left; and
// a feed that sends transactions other than those it announced is banned.
func TestMempoolFeedOverTheWire(t *testing.T) {
	clock := &feedClock{now: time.Now()}
	s, bans := newFeedTestService(t, clock)
	first, firstRemote := connectFeedPeer(t, s)
	second, secondRemote := connectFeedPeer(t, s)

	// The first peer is the feed, and peers still announce.
	s.offerMempoolFeed(first)
	s.offerMempoolFeed(second)
	expect(t, firstRemote.sendFilter, "sendmpfilter to the first peer")
	expectNone(t, secondRemote.sendFilter, "sendmpfilter to the second peer")
	expectNone(t, firstRemote.feeFilter, "feefilter before a filter came")
	if s.mempoolFeed.Load() != first {
		t.Fatal("the feed peer isn't kept")
	}

	// Its first filter turns announcements off, and its interval is
	// asked for.
	msg, reply := intervalOf(t, 7, 1, []byte{0x53, 0x61}, 1)
	firstRemote.peer.QueueMessage(msg, nil)
	for _, remote := range []*feedRemote{firstRemote, secondRemote} {
		if fee := expect(t, remote.feeFilter, "feefilter after a filter"); fee != bchutil.MaxSatoshi {
			t.Fatalf("fee filter %d, want one above any fee", fee)
		}
	}
	get := expect(t, firstRemote.getTxs, "getmptxs")
	if get.FirstSeq != 7 || get.LastSeq != 7 {
		t.Fatalf("asked for %d to %d", get.FirstSeq, get.LastSeq)
	}
	firstRemote.peer.QueueMessage(reply, nil)

	// A peer that connects now is told not to announce.
	third, thirdRemote := connectFeedPeer(t, s)
	s.offerMempoolFeed(third)
	if fee := expect(t, thirdRemote.feeFilter, "feefilter to a new peer"); fee != bchutil.MaxSatoshi {
		t.Fatalf("fee filter %d to a new peer", fee)
	}
	third.Disconnect()

	// A rotation hands the feed over and turns announcements on again.
	clock.add(2 * mpFeedRotate)
	s.rotateMempoolFeed()
	expect(t, secondRemote.sendFilter, "sendmpfilter to the second peer")
	for _, remote := range []*feedRemote{firstRemote, secondRemote} {
		if fee := expect(t, remote.feeFilter, "feefilter after a rotation"); fee != 0 {
			t.Fatalf("fee filter %d after a rotation, want 0", fee)
		}
	}
	if s.mempoolFeed.Load() != second {
		t.Fatal("the new feed isn't kept")
	}

	// The feed disconnects, by a request that removed it from the peers,
	// and the peer left becomes the feed.
	state := &peerState{
		persistentPeers: make(map[int32]*ServerPeer),
		outboundPeers:   map[int32]*ServerPeer{first.ID(): first},
		outboundGroups:  make(map[string]int),
	}
	s.handleDonePeerMsg(state, second)
	expect(t, firstRemote.sendFilter, "sendmpfilter to the peer left")
	if s.mempoolFeed.Load() != first {
		t.Fatal("the peer left isn't the feed")
	}

	// It announces an interval and sends other transactions for it.
	msg, reply = intervalOf(t, 9, 1, []byte{0x53, 0x62}, 5)
	firstRemote.peer.QueueMessage(msg, nil)
	expect(t, firstRemote.getTxs, "getmptxs from the new feed")
	reply.Txs[0].Tx = intervalTx([]byte{0x53, 0x63}, 77)
	reply.Txs[0].TxID = reply.Txs[0].Tx.TxHash()
	firstRemote.peer.QueueMessage(reply, nil)
	deadline := time.Now().Add(5 * time.Second)
	for len(bans.bans()) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	for _, reason := range bans.bans() {
		if reason != banman.InvalidMempoolInterval {
			t.Fatalf("banned for %v", reason)
		}
	}
	if len(bans.bans()) != 1 {
		t.Fatalf("bans %v, want the feed's", bans.bans())
	}
}

// TestMempoolFeedSilentOverTheWire checks that a feed that sends no filter
// while a transaction is announced is replaced once its time is up, and that
// the ticker asks the feed for an interval the score had no room for when
// its filter came, once the score has room.
func TestMempoolFeedSilentOverTheWire(t *testing.T) {
	clock := &feedClock{now: time.Now()}
	s, _ := newFeedTestService(t, clock)
	first, firstRemote := connectFeedPeer(t, s)
	second, secondRemote := connectFeedPeer(t, s)

	s.offerMempoolFeed(first)
	s.offerMempoolFeed(second)
	expect(t, firstRemote.sendFilter, "sendmpfilter to the first peer")
	s.mempoolIntervals.announcedTx(2)
	clock.add(mpFeedProveWait)
	s.rotateMempoolFeed()
	expect(t, secondRemote.sendFilter, "sendmpfilter to the second peer")
	if s.mempoolFeed.Load() != second {
		t.Fatal("the silent feed was kept")
	}

	// A filter arrives while the score has no room.
	if !second.mempoolScore.tryReserve(0, maxMempoolBanScore, maxMempoolBanScore) {
		t.Fatal("unable to hold the score")
	}
	msg, _ := intervalOf(t, 3, 1, []byte{0x53, 0x64}, 1)
	secondRemote.peer.QueueMessage(msg, nil)
	expect(t, secondRemote.feeFilter, "feefilter after the filter")
	expectNone(t, secondRemote.getTxs, "getmptxs without room in the score")

	// The ticker asks once there is room.
	second.mempoolScore.release(maxMempoolBanScore)
	s.wg.Add(1)
	go s.serveMempoolIntervals()
	get := expect(t, secondRemote.getTxs, "getmptxs from the ticker")
	if get.FirstSeq != 3 {
		t.Fatalf("the ticker asked for %d", get.FirstSeq)
	}
}

// TestScriptFiltersKeepTxRelay checks that on script filters a peer is asked
// to announce transactions in the version message, as a feed has yet to
// prove that it sends interval filters, and that blocks only mode isn't.
func TestScriptFiltersKeepTxRelay(t *testing.T) {
	s := &ChainService{filterType: wire.GCSFilterScripts}
	if newPeerConfig(newServerPeer(s, false)).DisableRelayTx {
		t.Error("script filters turned announcements off at the handshake")
	}
	s.blocksOnly = true
	if !newPeerConfig(newServerPeer(s, false)).DisableRelayTx {
		t.Error("blocks only mode asked for announcements")
	}
}

// TestMempoolWatchEntries checks that a large interval is matched with the
// addresses given to NotifyMempoolReceived too, each once.
func TestMempoolWatchEntries(t *testing.T) {
	s, _ := newFeedTestService(t, &feedClock{now: time.Now()})
	addr, err := bchutil.NewAddressPubKeyHash(make([]byte, 20), &s.chainParams)
	if err != nil {
		t.Fatal(err)
	}
	s.NotifyMempoolReceived([]bchutil.Address{addr})
	s.RequestMempoolFilter([]bchutil.Address{addr}, nil)
	script := []byte{0x76, 0xa9, 0x14}
	script = append(append(script, make([]byte, 20)...), 0x88, 0xac)
	key := builder.ScriptKey(script)
	if entries := s.mempoolIntervals.entries(); !sameEntries(entries, [][]byte{key[:]}) {
		t.Fatalf("entries %x, want the address's script key", entries)
	}
}

// keySet returns keys as the interval they matched holds them.
func keySet(keys ...[32]byte) map[string]struct{} {
	set := make(map[string]struct{})
	for _, key := range keys {
		set[string(key[:])] = struct{}{}
	}
	return set
}

// broadcast gives tx to SendTransaction.  The broadcaster is stopped, so it
// sends nothing, and the transaction is one we broadcast all the same.
func broadcast(t *testing.T, s *ChainService, tx *wire.MsgTx) {
	t.Helper()
	s.broadcaster = pushtx.NewBroadcaster(&pushtx.Config{})
	s.broadcaster.Stop()
	if err := s.SendTransaction(tx); err == nil {
		t.Fatal("a stopped broadcaster took a transaction")
	}
}

// TestMempoolTxHolds checks that a transaction holds a key by the script or
// category of an output or the script an input spends, and no other, that one of
// which only the ID is left holds the keys of the one we broadcast, and that one
// we merely have and only know by its ID holds none.
func TestMempoolTxHolds(t *testing.T) {
	s := &ChainService{mempool: NewMempool()}
	pubKey := append([]byte{0x02}, make([]byte, 32)...)
	addr, err := bchutil.NewAddressPubKeyHash(bchutil.Hash160(pubKey), &s.chainParams)
	if err != nil {
		t.Fatal(err)
	}
	spent, err := txscript.PayToAddrScript(addr)
	if err != nil {
		t.Fatal(err)
	}
	paid, category := []byte{0x52, 0x4f}, [32]byte{7}
	tx := intervalTx(paid, 1)
	tx.TxIn[0].SignatureScript = append([]byte{byte(len(pubKey))}, pubKey...)
	tx.TxOut[0].TokenData = wire.TokenData{CategoryID: category, Amount: 1, BitField: 0x10}
	full, idOnly := wire.MpTx{Tx: tx, TxID: tx.TxHash()}, wire.MpTx{TxID: tx.TxHash()}

	check := func(what string, mpTx wire.MpTx, sent bool) {
		t.Helper()
		for _, test := range []struct {
			name string
			key  [32]byte
			want bool
		}{
			{"the script it pays", builder.ScriptKey(paid), sent},
			{"its category", builder.CategoryKey(category), sent},
			{"the script it spends", builder.ScriptKey(spent), sent},
			{"another script", builder.ScriptKey([]byte{0x52, 0x50}), false},
		} {
			if got := s.mempoolTxHolds(mpTx, keySet(test.key)); got != test.want {
				t.Errorf("%s holds %s: %v, want %v", what, test.name, got, test.want)
			}
		}
	}
	check("the transaction", full, true)
	s.mempool.AddTransaction(bchutil.NewTx(tx))
	check("the ID of one we have", idOnly, false)
	broadcast(t, s, tx)
	check("the ID of one we broadcast", idOnly, true)
}

// TestMempoolIntervalMadeUp checks that a feed that makes up an interval to learn
// whether we watch a script is scored, also when it adds a transaction that is
// known to be ours and leaves its scripts out of the filter, and that an honest
// interval with that transaction isn't.
func TestMempoolIntervalMadeUp(t *testing.T) {
	s, _ := newFeedTestService(t, &feedClock{now: time.Now()})
	sp, remote := connectFeedPeer(t, s)
	s.offerMempoolFeed(sp)

	// We watch probed, which the feed wants to know, and the address that
	// it knows to be ours.
	probed := []byte{0x52, 0x50}
	key := builder.ScriptKey(probed)
	s.mempoolRequests.request([][]byte{key[:]})
	addr, err := bchutil.NewAddressPubKeyHash(make([]byte, 20), &s.chainParams)
	if err != nil {
		t.Fatal(err)
	}
	s.NotifyMempoolReceived([]bchutil.Address{addr})
	known, err := txscript.PayToAddrScript(addr)
	if err != nil {
		t.Fatal(err)
	}
	sent, payment := intervalTx(known, 1), intervalTx(known, 2)
	broadcast(t, s, sent)

	seq := uint32(0)
	for _, test := range []struct {
		name   string
		tx     *wire.MsgTx
		idOnly bool
		filter [][]byte
		want   uint32
	}{
		{"nothing of ours", intervalTx([]byte{0x51}, 3), false, [][]byte{probed},
			mpNoMatchBanScore},
		{"a payment to us", payment, false, [][]byte{probed}, mpNoMatchBanScore},
		{"our broadcast", sent, false, [][]byte{probed}, mpNoMatchBanScore},
		{"the ID of our broadcast", sent, true, [][]byte{probed}, mpNoMatchBanScore},
		{"a payment to us that the filter holds", payment, false, nil, 0},
		{"our broadcast, which the filter holds", sent, false, nil, 0},
		{"the ID of our broadcast, which the filter holds", sent, true, nil, 0},
	} {
		seq++
		txs := []*wire.MsgTx{test.tx}
		for i := range uint32(11) {
			txs = append(txs, intervalTx([]byte{0x51}, 100*seq+i))
		}
		msg, reply := mpIntervalMsgs(t, seq, txs)
		if test.filter != nil {
			msg.Data = filterOf(t, &msg.IntervalHash, test.filter)
		}
		if test.idOnly {
			reply.Txs[0].Tx = nil
		}
		before := sp.banScore.Int()
		sp.OnMpFilter(sp.Peer, msg)
		requireRun(t, expect(t, remote.getTxs, "getmptxs for "+test.name), seq, seq)
		sp.OnMpTxs(sp.Peer, reply)
		if got := sp.banScore.Int() - before; got != test.want {
			t.Errorf("%s: ban score %d, want %d", test.name, got, test.want)
		}
	}
}

// filterOf returns a filter for the interval with the given hash that holds only
// scripts.
func filterOf(t *testing.T, hash *chainhash.Hash, scripts [][]byte) []byte {
	t.Helper()
	keys := make([][]byte, len(scripts))
	for i, script := range scripts {
		key := builder.ScriptKey(script)
		keys[i] = key[:]
	}
	filter, err := gcs.BuildGCSFilter(builder.DefaultP, builder.DefaultM,
		builder.DeriveKey(hash), keys)
	if err != nil {
		t.Fatal(err)
	}
	data, err := filter.NBytes()
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// TestMempoolIntervalMatchedKeys checks that an interval holds each key that its
// filter matches, wherever it is among those we watch, and no other.
func TestMempoolIntervalMatchedKeys(t *testing.T) {
	scripts := make([][]byte, 101)
	entries := make([][]byte, len(scripts))
	for i := range scripts {
		scripts[i] = []byte{0x53, byte(i)}
		key := builder.ScriptKey(scripts[i])
		entries[i] = key[:]
	}
	m := newMempoolIntervals(10, func() [][]byte { return entries },
		func(*bchutil.Tx) {}, intervalClock)
	m.setFeed(1)
	for seq, held := range [][]int{{}, {0}, {50}, {100}, {3, 4, 77}} {
		msg, _ := intervalOf(t, uint32(seq), 12, []byte{0x51}, uint32(100*seq))
		in := [][]byte{{0x52}}
		want := make(map[string]struct{})
		for _, i := range held {
			in = append(in, scripts[i])
			want[string(entries[i])] = struct{}{}
		}
		msg.Data = filterOf(t, &msg.IntervalHash, in)
		mustOnFilter(t, m, 1, msg)
		if got := m.intervals[uint32(seq)].matched; !maps.Equal(got, want) {
			t.Errorf("filter with the scripts %v: %d keys matched, want %d", held,
				len(got), len(want))
		}
	}
}

// TestMempoolIntervalWithheld checks that an interval the feed leaves out while
// it answers later requests is asked for again at once, without the wait, and
// is given up after mpTxsTries requests.
func TestMempoolIntervalWithheld(t *testing.T) {
	other := []byte{0x53, 0x45}
	clock := &feedClock{now: intervalClock()}
	m := newMempoolIntervals(10, func() [][]byte { return nil },
		func(*bchutil.Tx) {}, clock.get)
	m.setFeed(1)
	held, _ := intervalOf(t, 1, 1, other, 1)
	mustOnFilter(t, m, 1, held)
	requireRun(t, m.next(allowMempoolScore), 1, 1)

	// Every later interval is answered, 5 seconds apart.
	for try := 1; try <= mpTxsTries; try++ {
		seq := uint32(2*try) + 1
		msg, reply := intervalOf(t, seq, 1, other, seq)
		mustOnFilter(t, m, 1, msg)
		requireRun(t, m.next(allowMempoolScore), seq, seq)
		clock.add(5 * time.Second)
		if err := m.onTxs(1, reply); err != nil {
			t.Fatal(err)
		}
		get := m.next(allowMempoolScore)
		if try < mpTxsTries {
			requireRun(t, get, 1, 1)
		} else if get != nil {
			t.Fatalf("asked for %d after %d requests", get.FirstSeq, try)
		}
	}
	if n := m.takeUnanswered(); n != 0 {
		t.Fatalf("a small interval counts as %d unanswered matches", n)
	}
}

// TestMempoolIntervalTail checks that the tail of a run the node cut off is
// asked for again once a later request is answered, and that a node that sends
// only the first interval of each request is not taken to withhold the rest.
func TestMempoolIntervalTail(t *testing.T) {
	watched := []byte{0x52, 0x46}
	key := builder.ScriptKey(watched)
	m := newMempoolIntervals(1, func() [][]byte { return [][]byte{key[:]} },
		func(*bchutil.Tx) {}, intervalClock)
	m.setFeed(1)
	const n = mpTxsTries + 3
	replies := make(map[uint32]*wire.MsgMpTxs)
	for seq := uint32(1); seq <= n; seq++ {
		msg, reply := intervalOf(t, seq, 1, watched, seq)
		mustOnFilter(t, m, 1, msg)
		replies[seq] = reply
	}
	for first := uint32(1); first <= n; first++ {
		requireRun(t, m.next(allowMempoolScore), first, n)

		// A later interval's answer shows that the run is finished.
		seq := 100 + 2*first
		msg, reply := intervalOf(t, seq, 1, watched, seq)
		mustOnFilter(t, m, 1, msg)
		requireRun(t, m.next(allowMempoolScore), seq, seq)
		for _, answer := range []*wire.MsgMpTxs{replies[first], reply} {
			if err := m.onTxs(1, answer); err != nil {
				t.Fatal(err)
			}
		}
	}
	if get := m.next(allowMempoolScore); get != nil {
		t.Fatalf("asked for %d to %d after every answer", get.FirstSeq, get.LastSeq)
	}
	if got := m.takeUnanswered(); got != 0 {
		t.Fatalf("%d intervals count as unanswered", got)
	}
}

// TestMempoolIntervalUnanswered checks that a matched interval the feed never
// sends counts against it, whichever way we stop asking: after mpTxsTries
// requests, however many transactions it claims, when it announces a sequence
// far ahead, or when it is replaced.  One asked for less than its wait before
// the feed is replaced doesn't.
func TestMempoolIntervalUnanswered(t *testing.T) {
	watched := []byte{0x52, 0x47}
	key := builder.ScriptKey(watched)
	start := func(claimed uint32) (*mempoolIntervals, *feedClock) {
		clock := &feedClock{now: intervalClock()}
		m := newMempoolIntervals(1, func() [][]byte { return [][]byte{key[:]} },
			func(*bchutil.Tx) {}, clock.get)
		m.setFeed(1)
		msg, _ := intervalOf(t, 1, 1, watched, 1)
		msg.TxCount = claimed
		mustOnFilter(t, m, 1, msg)
		requireRun(t, m.next(allowMempoolScore), 1, 1)
		return m, clock
	}
	require := func(m *mempoolIntervals, want uint32, what string) {
		t.Helper()
		if n := m.takeUnanswered(); n != want {
			t.Errorf("%s: %d unanswered, want %d", what, n, want)
		}
	}

	for _, claimed := range []uint32{1, mpTxsWaitMaxTxs, ^uint32(0)} {
		m, clock := start(claimed)
		for try := 1; try <= mpTxsTries; try++ {
			require(m, 0, "before the last request")
			clock.add(mpTxsWaitFor(uint64(claimed)))
			m.next(allowMempoolScore)
		}
		require(m, 1, "after the last request")
		require(m, 0, "counted again")
	}

	m, _ := start(1)
	ahead, _ := intervalOf(t, 1+mpIntervalsKept, 1, []byte{0x53}, 2)
	mustOnFilter(t, m, 1, ahead)
	m.next(allowMempoolScore)
	require(m, 1, "a sequence far ahead")

	m, clock := start(1)
	clock.add(2 * mpFeedRotate)
	m.next(allowMempoolScore)
	if _, changed := m.rotate([]int32{1, 2}); !changed {
		t.Fatal("the feed wasn't replaced")
	}
	require(m, 1, "a feed replaced after a request it didn't answer")

	// A feed that answers other requests slowly puts off when this one is
	// finished, but it counts once its own wait is over.
	for _, test := range []struct {
		age  time.Duration
		want uint32
	}{{mpTxsWaitFor(1) - 1, 0}, {mpTxsWaitFor(1), 1}} {
		m, clock := start(1)
		clock.add(test.age)
		m.lastTxs, m.rotateAt = clock.get(), clock.get()
		if m.next(allowMempoolScore); m.intervals[1].tries != 0 {
			t.Fatal("the request was finished")
		}
		if _, changed := m.rotate([]int32{1, 2}); !changed {
			t.Fatal("the feed wasn't replaced")
		}
		require(m, test.want, "a feed replaced before its request was finished")
	}
}

// TestMempoolIntervalWaitLimit checks that the wait stops growing with the
// number of transactions the feed claims at mpTxsWaitMaxTxs.
func TestMempoolIntervalWaitLimit(t *testing.T) {
	most := mpTxsWaitFor(mpTxsWaitMaxTxs)
	if mpTxsWaitFor(mpTxsWaitMaxTxs-1) >= most {
		t.Error("the wait stops growing before the limit")
	}
	if mpTxsWaitFor(mpTxsWaitMaxTxs+1) != most || mpTxsWaitFor(1<<62) != most {
		t.Error("the wait grows past the limit")
	}
}

// TestMempoolFeedQuiet checks that a feed that sent a filter and then no other
// for mpFeedQuietWait has to prove itself again, that neither an answer nor the
// same filter again counts, and that it is replaced once transactions are
// announced and it stays silent.
func TestMempoolFeedQuiet(t *testing.T) {
	clock := &feedClock{now: intervalClock()}
	m := newMempoolIntervals(10, func() [][]byte { return nil },
		func(*bchutil.Tx) {}, clock.get)
	m.offer(1)
	msg, reply := intervalOf(t, 1, 1, []byte{0x53, 0x48}, 1)
	mustOnFilter(t, m, 1, msg)
	requireRun(t, m.next(allowMempoolScore), 1, 1)

	clock.add(mpFeedQuietWait - time.Second)
	m.checkQuiet()
	if !m.relayOff() {
		t.Fatal("a feed had to prove itself again too soon")
	}
	if err := m.onTxs(1, reply); err != nil {
		t.Fatal(err)
	}
	mustOnFilter(t, m, 1, msg)
	clock.add(time.Second)
	m.checkQuiet()
	if m.relayOff() {
		t.Fatal("a quiet feed is still trusted")
	}

	// Nothing is announced, so it stays.  Then something is.
	clock.add(time.Hour)
	if m.rotateDue() {
		t.Fatal("a feed was replaced on a quiet network")
	}
	m.announcedTx(2)
	clock.add(mpFeedProveWait)
	if id, changed := m.rotate([]int32{1, 2}); !changed || id != 2 {
		t.Fatalf("rotated to %d, %v; want 2", id, changed)
	}
}

// TestMempoolFeedQuietAnswering checks that a feed gone quiet isn't replaced
// while it has time left to answer a request, as the transactions can hold up
// its filters on a slow link.
func TestMempoolFeedQuietAnswering(t *testing.T) {
	clock := &feedClock{now: intervalClock()}
	m := newMempoolIntervals(1000, func() [][]byte { return nil },
		func(*bchutil.Tx) {}, clock.get)
	m.offer(1)
	msg, _ := intervalOf(t, 1, 1, []byte{0x53, 0x4c}, 1)
	msg.TxCount = 900
	mustOnFilter(t, m, 1, msg)
	clock.add(mpFeedQuietWait)
	m.checkQuiet()
	if m.relayOff() {
		t.Fatal("a quiet feed is still trusted")
	}
	m.announcedTx(2)
	requireRun(t, m.next(allowMempoolScore), 1, 1)
	wait := mpTxsWaitFor(900)
	if wait <= mpFeedProveWait {
		t.Fatalf("the wait of %v is over before the feed has to prove itself", wait)
	}
	clock.add(wait - 1)
	if m.rotateDue() {
		t.Fatal("the feed is replaced while it has time to answer")
	}
	clock.add(1)
	if !m.rotateDue() {
		t.Fatal("the feed is kept after its time to answer")
	}
}

// TestMempoolAnswerNotAnnounced checks that what a peer announces right after we
// asked for its mempool doesn't show that the feed should have sent a filter,
// and that what it announces later, or another peer does, shows it.
func TestMempoolAnswerNotAnnounced(t *testing.T) {
	for _, test := range []struct {
		name   string
		peer   int32
		after  time.Duration
		counts bool
	}{
		{"at once", 1, 0, false},
		{"at the end of the wait", 1, mpMempoolAnswerWait - 1, false},
		{"after the wait", 1, mpMempoolAnswerWait, true},
		{"by another peer", 2, 0, true},
	} {
		clock := &feedClock{now: intervalClock()}
		m := newMempoolIntervals(10, func() [][]byte { return nil },
			func(*bchutil.Tx) {}, clock.get)
		m.offer(1)
		m.askedMempool(1)
		clock.add(test.after)
		m.announcedTx(test.peer)
		clock.add(mpFeedProveWait)
		if due := m.rotateDue(); due != test.counts {
			t.Errorf("announced %s: the feed has to go %v, want %v",
				test.name, due, test.counts)
		}
	}
}

// TestMempoolRequestFeeFilter checks that a peer is asked for its mempool without
// the fee filter that turns announcements off, as a node leaves transactions
// below it out of its answer, and that the filter is set again after it.
func TestMempoolRequestFeeFilter(t *testing.T) {
	s, _ := newFeedTestService(t, &feedClock{now: time.Now()})
	sp, remote := connectFeedPeer(t, s)
	s.offerMempoolFeed(sp)
	ask := func() {
		t.Helper()
		if !s.mempoolRequests.ask(sp, [][]byte{feedMempoolEntry}, nil) {
			t.Fatal("the peer couldn't be asked")
		}
		if fee := expect(t, remote.mempool, "mempool message"); fee != 0 {
			t.Fatalf("asked for the mempool with a fee filter of %d", fee)
		}
	}
	ask()
	expectNone(t, remote.feeFilter, "feefilter while transactions are announced")

	msg, _ := intervalOf(t, 1, 1, []byte{0x53, 0x4b}, 1)
	remote.peer.QueueMessage(msg, nil)
	if fee := expect(t, remote.feeFilter, "feefilter after a filter"); fee != bchutil.MaxSatoshi {
		t.Fatalf("fee filter %d, want one above any fee", fee)
	}
	ask()
	for _, want := range []int64{0, bchutil.MaxSatoshi} {
		if fee := expect(t, remote.feeFilter, "feefilter around the request"); fee != want {
			t.Fatalf("fee filter %d around the request, want %d", fee, want)
		}
	}
}

// TestMempoolRequestNewEntry checks that the transactions downloaded so far are
// downloaded again when the filter of a mempool matches an entry that wasn't
// looked for before, as they weren't checked against it, and not when it
// matches only one that was.
func TestMempoolRequestNewEntry(t *testing.T) {
	s, _ := newFeedTestService(t, &feedClock{now: time.Now()})
	sp, remote := connectFeedPeer(t, s)
	r := s.mempoolRequests
	r.peers = func() []*ServerPeer { return []*ServerPeer{sp} }
	r.synced = func() bool { return true }
	tx := bchutil.NewTx(intervalTx([]byte{0x51}, 1))
	for _, test := range []struct {
		name   string
		entry  []byte
		forget bool
	}{
		{"a new entry that is in the mempool", feedMempoolEntry, true},
		{"the same entry again", feedMempoolEntry, false},
		{"a new entry that isn't in the mempool", []byte{0x54, 0x02}, false},
	} {
		s.mempool.AddTransaction(tx)
		r.request([][]byte{test.entry})
		r.attempt()
		expect(t, remote.mempool, "mempool message for "+test.name)
		if have := s.mempool.HaveTransaction(tx.Hash()); have == test.forget {
			t.Errorf("%s: have the transaction %v, want %v", test.name, have,
				!test.forget)
		}
	}
}

// TestMempoolFeedReplacedOverTheWire checks that a match the feed didn't answer
// for counts toward its ban score when it is replaced, not toward that of the
// feed that takes its place.
func TestMempoolFeedReplacedOverTheWire(t *testing.T) {
	clock := &feedClock{now: time.Now()}
	s, _ := newFeedTestService(t, clock)
	watched := []byte{0x52, 0x4d}
	key := builder.ScriptKey(watched)
	s.mempoolRequests.request([][]byte{key[:]})
	first, firstRemote := connectFeedPeer(t, s)
	second, _ := connectFeedPeer(t, s)
	s.offerMempoolFeed(first)
	s.offerMempoolFeed(second)
	msg, _ := intervalOf(t, 1, 12, watched, 1)
	firstRemote.peer.QueueMessage(msg, nil)
	expect(t, firstRemote.getTxs, "getmptxs")

	clock.add(2 * mpFeedRotate)
	s.rotateMempoolFeed()
	if s.mempoolFeed.Load() != second {
		t.Fatal("the feed wasn't replaced")
	}
	if score := first.banScore.Int(); score != mpNoMatchBanScore {
		t.Errorf("ban score %d for a match without an answer, want %d", score,
			mpNoMatchBanScore)
	}
	if score := second.banScore.Int(); score != 0 {
		t.Errorf("ban score %d of the new feed", score)
	}
}

// TestMempoolFeedQuietOverTheWire checks that the peers of a feed gone quiet are
// told to announce transactions again, and that matches it doesn't answer for
// ban it.
func TestMempoolFeedQuietOverTheWire(t *testing.T) {
	clock := &feedClock{now: time.Now()}
	s, bans := newFeedTestService(t, clock)
	watched := []byte{0x52, 0x49}
	key := builder.ScriptKey(watched)
	s.mempoolRequests.request([][]byte{key[:]})
	first, firstRemote := connectFeedPeer(t, s)
	second, secondRemote := connectFeedPeer(t, s)
	s.offerMempoolFeed(first)
	s.offerMempoolFeed(second)

	msg, _ := intervalOf(t, 1, 12, watched, 1)
	firstRemote.peer.QueueMessage(msg, nil)
	expect(t, firstRemote.getTxs, "getmptxs")
	for _, remote := range []*feedRemote{firstRemote, secondRemote} {
		expect(t, remote.feeFilter, "feefilter after a filter")
	}
	clock.add(mpFeedQuietWait)
	s.rotateMempoolFeed()
	for _, remote := range []*feedRemote{firstRemote, secondRemote} {
		if fee := expect(t, remote.feeFilter, "feefilter for a quiet feed"); fee != 0 {
			t.Fatalf("fee filter %d for a quiet feed, want 0", fee)
		}
	}
	if s.mempoolFeed.Load() != first {
		t.Fatal("the feed was replaced before anything was announced")
	}

	for try := 1; try <= mpTxsTries; try++ {
		clock.add(mpTxsWaitFor(12))
		s.askMempoolIntervals()
	}
	if score := first.banScore.Int(); score != mpNoMatchBanScore {
		t.Fatalf("ban score %d for a match without an answer, want %d", score,
			mpNoMatchBanScore)
	}
	scoreUnanswered(first, BanThreshold/mpNoMatchBanScore)
	if len(bans.bans()) != 1 {
		t.Fatalf("bans %v, want the feed's", bans.bans())
	}
}

// TestMempoolFeedChangeRace changes the feed while filters arrive and peers
// come, and checks that the feed peer is the one the intervals are taken from,
// and that announcements are off only for a feed that has proved itself.
func TestMempoolFeedChangeRace(t *testing.T) {
	clock := &feedClock{now: time.Now()}
	s, _ := newFeedTestService(t, clock)
	var sent sync.Map
	s.sendMessage = func(sp *ServerPeer, msg wire.Message) {
		if fee, ok := msg.(*wire.MsgFeeFilter); ok {
			sent.Store(sp.ID(), fee.MinFee)
		}
	}
	var peers []*ServerPeer
	for range 3 {
		sp, _ := connectFeedPeer(t, s)
		peers = append(peers, sp)
	}
	s.offerMempoolFeed(peers[0])

	msg, _ := intervalOf(t, 1, 1, []byte{0x53, 0x4a}, 1)
	var wg sync.WaitGroup
	run := func(f func(i int)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 500 {
				f(i)
			}
		}()
	}
	for _, sp := range peers {
		run(func(int) { sp.OnMpFilter(nil, msg) })
	}
	run(func(int) {
		clock.add(2 * mpFeedRotate)
		s.rotateMempoolFeed()
	})
	run(func(i int) {
		sp := peers[1+i%2]
		s.doneMempoolFeed(sp)
		sent.Delete(sp.ID())
		s.offerMempoolFeed(sp)
	})
	run(func(int) { s.askMempoolIntervals() })
	wg.Wait()

	id, ok := s.mempoolIntervals.feed()
	if feed := s.mempoolFeed.Load(); ok != (feed != nil) || ok && feed.ID() != id {
		t.Fatalf("the feed peer is %v, the intervals' feed %d, %v", feed, id, ok)
	}
	off := s.mempoolIntervals.relayOff()
	if s.txRelayOff.Load() != off {
		t.Fatalf("announcements off %v, the feed proved itself %v", !off, off)
	}
	want := int64(0)
	if off {
		want = bchutil.MaxSatoshi
	}
	for _, sp := range peers {
		// One that came while they were on was told nothing.
		if fee, ok := sent.Load(sp.ID()); ok && fee != want || !ok && off {
			t.Errorf("peer %d was last told %v, want %d", sp.ID(), fee, want)
		}
	}
}
