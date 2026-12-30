// NOTE: THIS API IS UNSTABLE RIGHT NOW.
// TODO: Add functional options to ChainService instantiation.

package neutrino

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gcash/bchd/addrmgr"
	"github.com/gcash/bchd/blockchain"
	"github.com/gcash/bchd/btcjson"
	"github.com/gcash/bchd/chaincfg"
	"github.com/gcash/bchd/chaincfg/chainhash"
	"github.com/gcash/bchd/connmgr"
	"github.com/gcash/bchd/peer"
	"github.com/gcash/bchd/txscript"
	"github.com/gcash/bchd/wire"
	"github.com/gcash/bchutil"
	"github.com/gcash/bchutil/gcs/builder"
	"github.com/gcash/bchwallet/waddrmgr"
	"github.com/gcash/bchwallet/walletdb"
	"github.com/gcash/neutrino/banman"
	"github.com/gcash/neutrino/blockntfns"
	"github.com/gcash/neutrino/cache/lru"
	"github.com/gcash/neutrino/filterdb"
	"github.com/gcash/neutrino/headerfs"
	"github.com/gcash/neutrino/pushtx"
)

// These are exported variables so they can be changed by users.
//
// TODO: Export functional options for these as much as possible so they can be
// changed call-to-call.
var (
	// ConnectionRetryInterval is the base amount of time to wait in
	// between retries when connecting to persistent peers.  It is adjusted
	// by the number of retries such that there is a retry backoff.
	ConnectionRetryInterval = time.Second * 5

	// ConnectTimeout is how long the default dialer waits for a peer to
	// accept a connection, as in bchd, so that an address that doesn't
	// answer gives up its connection slot instead of holding it until the
	// operating system gives up, which takes minutes.
	ConnectTimeout = time.Second * 30

	// UserAgentName is the user agent name and is used to help identify
	// ourselves to other bitcoin peers.
	UserAgentName = "neutrino"

	// UserAgentVersion is the user agent version and is used to help
	// identify ourselves to other bitcoin peers.
	UserAgentVersion = "0.0.5-beta"

	// Services describes the services that are supported by the server.
	Services = wire.SFNodeCF

	// RequiredServices describes the services that are required to be
	// supported by outbound peers.
	RequiredServices = wire.SFNodeNetwork | wire.SFNodeCF

	// BanThreshold is the maximum ban score before a peer is banned.
	BanThreshold = uint32(100)

	// BanDuration is the duration of a ban.
	BanDuration = time.Hour * 24

	// TargetOutbound is the number of outbound peers to target.
	TargetOutbound = 8

	// MaxPeers is the maximum number of connections the client maintains.
	MaxPeers = 125

	// DisableDNSSeed disables getting initial addresses for Bitcoin nodes
	// from DNS.
	DisableDNSSeed = false

	// DefaultFilterCacheSize is the size (in bytes) of filters neutrino
	// will keep in memory if no size is specified in the neutrino.Config.
	// Since we utilize the cache during batch filter fetching, it is
	// beneficial if it is able to to keep a whole batch. The current batch
	// size is 1000, so we default to 30 MB, which can fit about 1450 to
	// 2300 mainnet filters.
	DefaultFilterCacheSize uint64 = 3120 * 10 * 1000

	// DefaultBlockCacheSize is the size (in bytes) of blocks neutrino will
	// keep in memory if no size is specified in the neutrino.Config.
	DefaultBlockCacheSize uint64 = 4096 * 10 * 1000 // 40 MB
)

// isDevNetwork indicates if the chain is a private development network, namely
// simnet or regtest/regnet.
func isDevNetwork(net wire.BitcoinNet) bool {
	return net == chaincfg.SimNetParams.Net ||
		net == chaincfg.RegressionNetParams.Net
}

// updatePeerHeightsMsg is a message sent from the blockmanager to the server
// after a new block has been accepted. The purpose of the message is to update
// the heights of peers that were known to announce the block before we
// connected it to the main chain or recognized it as an orphan. With these
// updates, peer heights will be kept up to date, allowing for fresh data when
// selecting sync peer candidacy.
type updatePeerHeightsMsg struct {
	newHash    *chainhash.Hash
	newHeight  int32
	originPeer *ServerPeer
}

// peerState maintains state of inbound, persistent, outbound peers as well
// as banned peers and outbound groups.
type peerState struct {
	outboundPeers   map[int32]*ServerPeer
	persistentPeers map[int32]*ServerPeer
	outboundGroups  map[string]int
}

// Count returns the count of all known peers.
func (ps *peerState) Count() int {
	return len(ps.outboundPeers) + len(ps.persistentPeers)
}

// forAllOutboundPeers is a helper function that runs closure on all outbound
// peers known to peerState.
func (ps *peerState) forAllOutboundPeers(closure func(sp *ServerPeer)) {
	for _, e := range ps.outboundPeers {
		closure(e)
	}
	for _, e := range ps.persistentPeers {
		closure(e)
	}
}

// forAllPeers is a helper function that runs closure on all peers known to
// peerState.
func (ps *peerState) forAllPeers(closure func(sp *ServerPeer)) {
	ps.forAllOutboundPeers(closure)
}

// spMsg represents a message over the wire from a specific peer.
type spMsg struct {
	sp  *ServerPeer
	msg wire.Message
}

// spMsgSubscription sends all messages from a peer over a channel, allowing
// pluggable filtering of the messages.
type spMsgSubscription struct {
	msgChan  chan<- spMsg
	quitChan <-chan struct{}
}

// ServerPeer extends the peer to maintain state shared by the server and the
// blockmanager.
type ServerPeer struct {
	// The following variables must only be used atomically
	feeFilter int64

	*peer.Peer

	connReq    *connmgr.ConnReq
	server     *ChainService
	persistent bool
	//nolint:unused // retained for future use.
	continueHash *chainhash.Hash
	//nolint:unused // retained for future use.
	requestQueue   []*wire.InvVect
	knownAddresses map[string]struct{}
	//nolint:unused // retained for future use.
	banScore connmgr.DynamicBanScore
	quit     chan struct{}

	// mempoolScore mirrors the ban score that the peer keeps for us, for
	// our requests for its mempool and for the leaves and proofs of a
	// script filter's entry tree. The check that one more still fits and
	// the add that counts it are one step, so two senders cannot each see
	// room and together pass the score the peer bans at.
	mempoolScore banScoreMirror

	// bytesIn counts the bytes read from the peer's connection as they
	// arrive, those of a message not yet whole too, so that a peer slow to
	// send a large block still shows it's there.
	bytesIn atomic.Uint64

	// lastRead is when the peer's connection last gave a byte, in Unix
	// nanoseconds, or when it was made.
	lastRead atomic.Int64

	// The following map of subcribers is used to subscribe to messages
	// from the peer. This allows broadcast to multiple subscribers at
	// once, allowing for multiple queries to be going to multiple peers at
	// any one time. The mutex is for subscribe/unsubscribe functionality.
	// The sends on these channels WILL NOT block; any messages the channel
	// can't accept will be dropped silently.
	recvSubscribers map[spMsgSubscription]struct{}
	mtxSubscribers  sync.RWMutex
}

// newServerPeer returns a new ServerPeer instance. The peer needs to be set by
// the caller.
func newServerPeer(s *ChainService, isPersistent bool) *ServerPeer {
	return &ServerPeer{
		server:          s,
		persistent:      isPersistent,
		knownAddresses:  make(map[string]struct{}),
		quit:            make(chan struct{}),
		recvSubscribers: make(map[spMsgSubscription]struct{}),
	}
}

// newestBlock returns the current best block hash and height using the format
// required by the configuration for the peer package.
func (sp *ServerPeer) newestBlock() (*chainhash.Hash, int32, error) {
	bestHeader, bestHeight, err := sp.server.BlockHeaders.ChainTip()
	if err != nil {
		return nil, 0, err
	}
	bestHash := bestHeader.BlockHash()
	return &bestHash, int32(bestHeight), nil
}

// addKnownAddresses adds the given addresses to the set of known addresses to
// the peer to prevent sending duplicate addresses.
func (sp *ServerPeer) addKnownAddresses(addresses []*wire.NetAddressV2) {
	for _, na := range addresses {
		sp.knownAddresses[addrmgr.NetAddressKey(na)] = struct{}{}
	}
}

// addressKnown true if the given address is already known to the peer.
//
//nolint:unused // retained for future use.
func (sp *ServerPeer) addressKnown(na *wire.NetAddressV2) bool {
	_, exists := sp.knownAddresses[addrmgr.NetAddressKey(na)]
	return exists
}

// addBanScore increases the persistent and decaying ban score fields by the
// values passed as parameters. If the resulting score exceeds half of the ban
// threshold, a warning is logged including the reason provided. Further, if
// the score is above the ban threshold, the peer will be banned and
// disconnected.
//
//nolint:unused // retained for future use.
func (sp *ServerPeer) addBanScore(persistent, transient uint32, reason string) {
	// No warning is logged and no score is calculated if banning is
	// disabled.
	warnThreshold := BanThreshold >> 1
	if transient == 0 && persistent == 0 {
		// The score is not being increased, but a warning message is
		// still logged if the score is above the warn threshold.
		score := sp.banScore.Int()
		if score > warnThreshold {
			log.Warnf("Misbehaving peer %s: %s -- ban score is "+
				"%d, it was not increased this time", sp,
				reason, score)
		}
		return
	}

	score := sp.banScore.Increase(persistent, transient)
	if score > warnThreshold {
		log.Warnf("Misbehaving peer %s: %s -- ban score increased to %d",
			sp, reason, score)

		if score > BanThreshold {
			peerAddr := sp.Addr()
			err := sp.server.BanPeer(
				peerAddr, banman.ExceededBanThreshold,
			)
			if err != nil {
				log.Errorf("Unable to ban peer %v: %v",
					peerAddr, err)
			}

			sp.Disconnect()
		}
	}
}

// OnVerAck is invoked when a peer receives a verack bitcoin message and is used
// to kick start communication with them.
func (sp *ServerPeer) OnVerAck(_ *peer.Peer, _ *wire.MsgVerAck) {
	sp.server.AddPeer(sp)
}

// OnVersion is invoked when a peer receives a version bitcoin message
// and is used to negotiate the protocol version details as well as kick start
// the communications.
func (sp *ServerPeer) OnVersion(_ *peer.Peer, msg *wire.MsgVersion) *wire.MsgReject {
	// Add the remote peer time as a sample for creating an offset against
	// the local clock to keep the network time in sync.
	sp.server.timeSource.AddTimeSample(sp.Addr(), msg.Timestamp)

	// Check to see if the peer supports the latest protocol version and
	// service bits required to service us. If not, then we'll disconnect
	// so we can find compatible peers.
	peerServices := sp.Services()
	if peerServices&wire.SFNodeCF != wire.SFNodeCF {
		peerAddr := sp.Addr()
		err := sp.server.BanPeer(peerAddr, banman.NoCompactFilters)
		if err != nil {
			log.Errorf("Unable to ban peer %v: %v", peerAddr, err)
		}

		if sp.connReq != nil {
			sp.server.connManager.Remove(sp.connReq.ID())
		}

		return nil
	}

	// Update the address manager with the advertised services for outbound
	// connections in case they have changed. This is not done for inbound
	// connections to help prevent malicious behavior.
	if !sp.Inbound() {
		sp.server.addrManager.SetServices(sp.NA(), msg.Services)
	}

	return nil
}

// OnInv is invoked when a peer receives an inv bitcoin message and is
// used to examine the inventory being advertised by the remote peer and react
// accordingly.  We pass the message down to blockmanager which will call
// QueueMessage with any appropriate responses.
func (sp *ServerPeer) OnInv(p *peer.Peer, msg *wire.MsgInv) {
	log.Tracef("Got inv with %d items from %s", len(msg.InvList), p.Addr())
	newInv := wire.NewMsgInvSizeHint(uint(len(msg.InvList)))
	for _, invVect := range msg.InvList {
		if invVect.Type == wire.InvTypeTx {
			// A transaction announced to us shows that a mempool
			// interval feed that serves filters would send some.
			if m := sp.server.mempoolIntervals; m != nil {
				m.announcedTx(sp.ID())
			}
			if sp.server.blocksOnly {
				log.Tracef("Ignoring tx %s in inv from %v -- "+
					"SPV mode", invVect.Hash, sp)
				if sp.ProtocolVersion() >= wire.BIP0037Version {
					log.Infof("Peer %v is announcing "+
						"transactions -- disconnecting", sp)
					sp.Disconnect()
					return
				}
				continue
			}
		}
		err := newInv.AddInvVect(invVect)
		if err != nil {
			log.Errorf("Failed to add inventory vector: %s", err)
			break
		}
	}

	if len(newInv.InvList) > 0 {
		sp.server.blockManager.QueueInv(newInv, sp)
	}
}

// OnNotFound is invoked when a peer answers that it doesn't have what it was
// asked for, as for a transaction it announced and then dropped. The block
// manager asks another peer for such a transaction.
func (sp *ServerPeer) OnNotFound(_ *peer.Peer, msg *wire.MsgNotFound) {
	sp.server.blockManager.QueueNotFound(msg, sp)
}

// OnTx is invoked when a peer sends us a new transaction. We will will pass it
// into the blockmanager for further processing.
func (sp *ServerPeer) OnTx(_ *peer.Peer, msg *wire.MsgTx) {
	if sp.server.blocksOnly {
		log.Tracef("Ignoring tx %v from %v - blocksonly enabled",
			msg.TxHash(), sp)
		return
	}
	sp.server.blockManager.QueueTx(bchutil.NewTx(msg), sp)
}

// deliverMempoolTx takes a transaction of a mempool interval we asked for.
// An interval asked again after its answer was lost can bring a transaction
// we already have, which is not reported again.
func (s *ChainService) deliverMempoolTx(tx *bchutil.Tx) {
	if s.mempool.HaveTransaction(tx.Hash()) {
		return
	}
	s.mempool.AddTransaction(tx)
}

// OnMpFilter is invoked when a peer sends the script filter of one interval
// of transactions it admitted to its mempool.  Only the feed peer is kept.
// The feed's first filter shows that it serves them, and peers then needn't
// announce transactions.  Pending intervals are then asked for while the ban
// score allows.
func (sp *ServerPeer) OnMpFilter(_ *peer.Peer, msg *wire.MsgMpFilter) {
	s := sp.server
	m := s.mempoolIntervals
	if m == nil {
		return
	}
	if err := m.onFilter(sp.ID(), msg); err != nil {
		s.banMempoolInterval(sp, err)
		return
	}
	s.mempoolFeedMtx.Lock()
	s.syncTxRelay()
	s.mempoolFeedMtx.Unlock()
	s.askMempoolIntervals()
}

// OnMpTxs is invoked when a peer sends the transactions of an interval of its
// mempool.  A message that is not what the peer announced bans and
// disconnects the peer.  An interval fetched on a match that holds nothing
// we watch adds to the peer's ban score.
func (sp *ServerPeer) OnMpTxs(_ *peer.Peer, msg *wire.MsgMpTxs) {
	s := sp.server
	m := s.mempoolIntervals
	if m == nil {
		return
	}
	switch err := m.onTxs(sp.ID(), msg); {
	case errors.Is(err, errMpTxsNoMatch):
		sp.addBanScore(mpNoMatchBanScore, 0, err.Error())
	case err != nil:
		s.banMempoolInterval(sp, err)
	}
}

// mempoolWatchEntries returns what the filter of a large mempool interval is
// matched with: the keys of the scripts RequestMempoolFilter was given, and
// of the addresses NotifyMempoolReceived was, whose payments reach the
// callbacks.
func (s *ChainService) mempoolWatchEntries() [][]byte {
	return append(s.mempoolRequests.entryList(), s.mempool.watchedScriptKeys()...)
}

// mempoolOurs returns a function that reports whether a transaction of a mempool
// interval holds something we watch now: an output whose script or token
// category we watch, or an input that spends from an address we watch.  A
// transaction we broadcast does too, also when it was mined before the feed
// answered and only its ID is left.  One we merely have doesn't, as the feed
// sent us most of those and could add one to an interval it made up.
func (s *ChainService) mempoolOurs() func(tx wire.MpTx) bool {
	watched := make(map[[32]byte]struct{})
	for _, entry := range s.mempoolWatchEntries() {
		if len(entry) == 32 {
			watched[[32]byte(entry)] = struct{}{}
		}
	}
	return func(tx wire.MpTx) bool {
		if _, ok := s.broadcastTxs.Load(tx.TxID); ok {
			return true
		}
		if tx.Tx == nil {
			return false
		}
		for _, txOut := range tx.Tx.TxOut {
			if _, ok := watched[builder.ScriptKey(txOut.PkScript)]; ok {
				return true
			}
			if !txOut.TokenData.IsEmpty() {
				key := builder.CategoryKey(txOut.TokenData.CategoryID)
				if _, ok := watched[key]; ok {
					return true
				}
			}
		}
		for _, txIn := range tx.Tx.TxIn {
			for _, script := range inputScripts(txIn) {
				if _, ok := watched[builder.ScriptKey(script)]; ok {
					return true
				}
			}
		}
		return false
	}
}

// banMempoolInterval bans and disconnects a feed that sent a mempool interval
// that is not what it announced.  A disconnect alone would let the peer come
// back and send it again, and a made-up count on a large interval is how a
// peer would probe which interval matched.
func (s *ChainService) banMempoolInterval(sp *ServerPeer, err error) {
	log.Warnf("Banning peer %v: %v", sp, err)
	banErr := s.BanPeer(sp.Addr(), banman.InvalidMempoolInterval)
	if banErr != nil {
		log.Errorf("Unable to ban peer %v: %v", sp, banErr)
	}
	sp.Disconnect()
}

// watchMempools makes what asks our peers for the transactions in their mempools
// once synced returns true and, on script filters, what learns of those admitted
// later from the filters of intervals, by the given floor and clock.
func (s *ChainService) watchMempools(floor uint32, synced func() bool,
	now func() time.Time) {

	s.mempoolRequests = newMempoolRequester(s.Peers, synced, s.quit)
	s.mempoolRequests.filterType = s.filterType
	s.mempoolRequests.sendMemPool = s.askMempool
	s.mempoolRequests.forget = s.mempool.Clear
	s.sendMessage = func(sp *ServerPeer, msg wire.Message) {
		sp.QueueMessage(msg, nil)
	}

	// Interval filters take the place of transaction announcements once a
	// feed sends them.  A service that only wants blocks asks for neither.
	if s.filterType == wire.GCSFilterScripts && !s.blocksOnly {
		s.mempoolIntervals = newMempoolIntervals(floor,
			s.mempoolWatchEntries, s.deliverMempoolTx, now)
		s.mempoolIntervals.ours = s.mempoolOurs
	}
}

// askMempoolIntervals sends the feed a getmptxs for each pending run the ban
// score allows, and counts the matches it never answered for toward its own.
// It does nothing when the feed is gone.  The check that the score has room and
// the add that counts the request are one step.
func (s *ChainService) askMempoolIntervals() {
	m := s.mempoolIntervals
	if m == nil {
		return
	}
	s.mempoolFeedMtx.Lock()
	sp := s.mempoolFeed.Load()
	if sp == nil {
		s.mempoolFeedMtx.Unlock()
		return
	}
	for {
		get := m.next(func() bool {
			return sp.mempoolScore.tryReserve(mpTxsBanScore, 0, maxMempoolBanScore)
		})
		if get == nil {
			break
		}
		s.sendMessage(sp, get)
	}
	unanswered := m.takeUnanswered()
	s.mempoolFeedMtx.Unlock()
	scoreUnanswered(sp, unanswered)
}

// scoreUnanswered adds to the ban score of a feed for n mempool intervals it was
// asked for because their filter matched, and never sent.
func scoreUnanswered(sp *ServerPeer, n uint32) {
	if n > 0 {
		sp.addBanScore(n*mpNoMatchBanScore, 0, "mempool intervals whose "+
			"filter matched were not sent")
	}
}

// rotateMempoolFeed replaces the feed when mempoolIntervals says it is time:
// one that sent no filter while transactions were announced to us, one kept
// its time, or none.  Then it has a feed that has gone quiet prove itself again,
// with peers announcing transactions.  In this order a feed kept its time is
// replaced when the process was suspended meanwhile, too.
func (s *ChainService) rotateMempoolFeed() {
	m := s.mempoolIntervals
	if m == nil {
		return
	}
	s.mempoolFeedMtx.Lock()
	old := s.mempoolFeed.Load()
	var unanswered uint32
	if m.rotateDue() {
		if id, changed := m.rotate(s.connectedMempoolPeers()); changed {
			unanswered = m.takeUnanswered()
			s.useMempoolFeed(id)
		}
	}
	m.checkQuiet()
	s.syncTxRelay()
	s.mempoolFeedMtx.Unlock()
	if old != nil {
		scoreUnanswered(old, unanswered)
	}
}

// serveMempoolIntervals replaces the feed when it is time and asks the feed
// for pending intervals once a second until the service stops.  A match the
// score could not take when its filter arrived is fetched once the score has
// decayed, even if no later interval comes.
func (s *ChainService) serveMempoolIntervals() {
	defer s.wg.Done()
	ticker := time.NewTicker(mpIntervalTick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.rotateMempoolFeed()
			s.askMempoolIntervals()
		case <-s.quit:
			return
		}
	}
}

// OnHeaders is invoked when a peer receives a headers bitcoin
// message.  The message is passed down to the block manager.
func (sp *ServerPeer) OnHeaders(p *peer.Peer, msg *wire.MsgHeaders) {
	log.Tracef("Got headers with %d items from %s", len(msg.Headers),
		p.Addr())
	sp.server.blockManager.QueueHeaders(msg, sp)
}

// OnFeeFilter is invoked when a peer receives a feefilter bitcoin message and
// is used by remote peers to request that no transactions which have a fee rate
// lower than provided value are inventoried to them.  The peer will be
// disconnected if an invalid fee filter value is provided.
func (sp *ServerPeer) OnFeeFilter(_ *peer.Peer, msg *wire.MsgFeeFilter) {
	// Check that the passed minimum fee is a valid amount.
	if msg.MinFee < 0 || msg.MinFee > bchutil.MaxSatoshi {
		log.Debugf("Peer %v sent an invalid feefilter '%v' -- "+
			"disconnecting", sp, bchutil.Amount(msg.MinFee))
		sp.Disconnect()
		return
	}

	atomic.StoreInt64(&sp.feeFilter, msg.MinFee)
}

// OnReject is invoked when a peer receives a reject bitcoin message and is
// used to notify the server about a rejected transaction.
func (sp *ServerPeer) OnReject(_ *peer.Peer, _ *wire.MsgReject) {
	// TODO(roaseef): log?
}

// OnAddr is invoked when a peer receives an addr bitcoin message and is
// used to notify the server about advertised addresses.
func (sp *ServerPeer) OnAddr(_ *peer.Peer, msg *wire.MsgAddr) {
	// Ignore addresses when running on a private development network.  This
	// helps prevent the network from becoming another public test network
	// since it will not be able to learn about other peers that have not
	// specifically been provided.
	if isDevNetwork(sp.server.chainParams.Net) {
		return
	}

	// Ignore old style addresses which don't include a timestamp.
	if sp.ProtocolVersion() < wire.NetAddressTimeVersion {
		return
	}

	// A message that has no addresses is invalid.
	if len(msg.AddrList) == 0 {
		log.Errorf("Command [%s] from %s does not contain any "+
			"addresses", msg.Command(), sp.Addr())
		sp.Disconnect()
		return
	}

	var addrsSupportingServices []*wire.NetAddressV2
	for _, na := range msg.AddrList {
		// Don't add more address if we're disconnecting.
		if !sp.Connected() {
			return
		}

		// Skip any that don't advertise our required services.
		if na.Services&RequiredServices != RequiredServices {
			continue
		}

		// Set the timestamp to 5 days ago if it's more than 24 hours
		// in the future so this address is one of the first to be
		// removed when space is needed.
		now := time.Now()
		if na.Timestamp.After(now.Add(time.Minute * 10)) {
			na.Timestamp = now.Add(-1 * time.Hour * 24 * 5)
		}

		addrsSupportingServices = append(addrsSupportingServices,
			wire.NetAddressV2FromLegacy(na))

	}

	// Ignore any addr messages if none of them contained our required
	// services.
	if len(addrsSupportingServices) == 0 {
		return
	}

	// Add address to known addresses for this peer.
	sp.addKnownAddresses(addrsSupportingServices)

	// Add addresses to server address manager.  The address manager handles
	// the details of things such as preventing duplicate addresses, max
	// addresses, and last seen updates.
	// XXX bitcoind gives a 2 hour time penalty here, do we want to do the
	// same?
	sp.server.addrManager.AddAddresses(addrsSupportingServices, sp.NA())
}

// OnRead is invoked when a peer receives a message and it is used to update
// the bytes received by the server.
func (sp *ServerPeer) OnRead(_ *peer.Peer, bytesRead int, msg wire.Message,
	_ error) {

	sp.server.AddBytesReceived(uint64(bytesRead))

	// Send a message to each subscriber. Each message gets its own
	// goroutine to prevent blocking on the mutex lock.
	// TODO: Flood control.
	sp.mtxSubscribers.RLock()
	defer sp.mtxSubscribers.RUnlock()
	for subscription := range sp.recvSubscribers {
		go func(subscription spMsgSubscription) {
			select {
			case <-subscription.quitChan:
			case subscription.msgChan <- spMsg{
				msg: msg,
				sp:  sp,
			}:
			}
		}(subscription)
	}
}

// subscribeRecvMsg handles adding OnRead subscriptions to the server peer.
func (sp *ServerPeer) subscribeRecvMsg(subscription spMsgSubscription) {
	sp.mtxSubscribers.Lock()
	defer sp.mtxSubscribers.Unlock()
	sp.recvSubscribers[subscription] = struct{}{}
}

// unsubscribeRecvMsgs handles removing OnRead subscriptions from the server
// peer.
func (sp *ServerPeer) unsubscribeRecvMsgs(subscription spMsgSubscription) {
	sp.mtxSubscribers.Lock()
	defer sp.mtxSubscribers.Unlock()
	delete(sp.recvSubscribers, subscription)
}

// OnWrite is invoked when a peer sends a message and it is used to update
// the bytes sent by the server.
func (sp *ServerPeer) OnWrite(_ *peer.Peer, bytesWritten int, _ wire.Message, _ error) {
	sp.server.AddBytesSent(uint64(bytesWritten))
}

// Config is a struct detailing the configuration of the chain service.
type Config struct {
	// DataDir is the directory that neutrino will store all header
	// information within.
	DataDir string

	// Database is an *open* database instance that we'll use to storm
	// indexes of teh chain.
	Database walletdb.DB

	// ChainParams is the chain that we're running on.
	ChainParams chaincfg.Params

	// ConnectPeers is a slice of hosts that should be connected to on
	// startup, and be established as persistent peers.
	//
	// NOTE: If specified, we'll *only* connect to this set of peers and
	// won't attempt to automatically seek outbound peers.
	ConnectPeers []string

	// AddPeers is a slice of hosts that should be connected to on startup,
	// and be maintained as persistent peers.
	AddPeers []string

	// Dialer is an optional function closure that will be used to
	// establish outbound TCP connections. If specified, then the
	// connection manager will use this in place of net.Dial for all
	// outbound connection attempts.
	Dialer func(addr net.Addr) (net.Conn, error)

	// NameResolver is an optional function closure that will be used to
	// lookup the IP of any host. If specified, then the address manager,
	// along with regular outbound connection attempts will use this
	// instead.
	NameResolver func(host string) ([]net.IP, error)

	// FilterCacheSize indicates the size (in bytes) of filters the cache will
	// hold in memory at most.
	FilterCacheSize uint64

	// BlockCacheSize indicates the size (in bytes) of blocks the block
	// cache will hold in memory at most.
	BlockCacheSize uint64

	// BlocksOnly sets whether or not to download unconfirmed transactions
	// off the wire. If true the ChainService will send notifications when an
	// unconfirmed transaction matches a watching address. The trade-off here is
	// you're going to use a lot more bandwidth but it may be acceptable for apps
	// which only run for brief periods of time.
	BlocksOnly bool

	// Proxy is an address to use to connect remote peers using the socks5 proxy.
	Proxy string

	// PersistToDisk indicates whether the filter should also be written
	// to disk in addition to the memory cache. For "normal" wallets, they'll
	// almost never need to re-match a filter once it's been fetched unless
	// they're doing something like a key import.
	PersistToDisk bool

	// AssertFilterHeader is an optional field that allows the creator of
	// the ChainService to ensure that if any chain data exists, it's
	// compliant with the expected filter header state. If neutrino starts
	// up and this filter header state has diverged, then it'll remove the
	// current on disk filter headers to sync them anew.
	AssertFilterHeader *headerfs.FilterHeader

	// FilterType is the type of the filters the ChainService syncs and
	// matches: the regular filter by default, or wire.GCSFilterScripts
	// for the script filter, which lists the scripts of the outputs a
	// block creates and spends and the token categories of both.  Peers
	// that don't serve the type are disconnected.
	FilterType wire.FilterType

	// MempoolFetchFloor is how many transactions an interval of mempool
	// transactions must hold before its filter is consulted.  An interval
	// with fewer transactions than this is always downloaded, as a wallet
	// on regular filters downloads every transaction.  One with this many
	// or more is downloaded only when its filter matches something the
	// wallet watches, which tells the peer that one of that many
	// transactions is of interest.  A larger value gives more privacy and
	// more data.  Zero means the default.
	MempoolFetchFloor uint32

	// BroadcastTimeout is the amount of time we'll wait before giving up on
	// a transaction broadcast attempt. Broadcasting transactions consists
	// of three steps:
	//
	// 1. Neutrino sends an inv for the transaction.
	// 2. The recipient node determines if the inv is known, and if it's
	//    not, replies with a getdata message.
	// 3. Neutrino sends the raw transaction.
	//
	// If this is zero or negative, pushtx.DefaultBroadcastTimeout is used.
	BroadcastTimeout time.Duration
}

// FilterType returns the type of the filters the ChainService syncs.
func (s *ChainService) FilterType() wire.FilterType {
	return s.filterType
}

// FilterHeaders returns the store of the filter headers the ChainService
// syncs: RegFilterHeaders, or ScriptFilterHeaders when it syncs script
// filters.
func (s *ChainService) FilterHeaders() *headerfs.FilterHeaderStore {
	return s.filterHeaders
}

// ChainService is instantiated with functional options
type ChainService struct {
	// The following variables must only be used atomically.
	// Putting the uint64s first makes them 64-bit aligned for 32-bit systems.
	bytesReceived uint64 // Total bytes received from all peers since start.
	bytesSent     uint64 // Total bytes sent by all peers since start.
	started       int32
	shutdown      int32

	FilterDB         filterdb.FilterDatabase
	BlockHeaders     headerfs.BlockHeaderStore
	RegFilterHeaders *headerfs.FilterHeaderStore
	persistToDisk    bool

	// ScriptFilterHeaders holds the filter headers when the service syncs
	// script filters, in place of RegFilterHeaders, which is then nil.
	ScriptFilterHeaders *headerfs.FilterHeaderStore

	// filterType is the type of the filters we sync, and filterHeaders
	// the store of their headers: one of the two above.
	filterType    wire.FilterType
	filterHeaders *headerfs.FilterHeaderStore

	// dataDir and db are where the header stores are, that of the filter
	// type we don't sync too.
	dataDir string
	db      walletdb.DB

	FilterCache *lru.Cache
	BlockCache  *lru.Cache

	// queryPeers will be called to send messages to one or more peers,
	// expecting a response.
	queryPeers func(wire.Message, func(*ServerPeer, wire.Message,
		chan<- struct{}), ...QueryOption)

	// queryBatch will be called to distribute a batch of messages across
	// our connected peers.
	queryBatch func([]wire.Message, func(*ServerPeer, wire.Message,
		wire.Message) bool, <-chan struct{}, ...QueryOption)

	chainParams          chaincfg.Params
	addrManager          *addrmgr.AddrManager
	connManager          *connmgr.ConnManager
	blockManager         *blockManager
	blockSubscriptionMgr *blockntfns.SubscriptionManager
	newPeers             chan *ServerPeer
	donePeers            chan *ServerPeer
	query                chan interface{}
	firstPeerConnect     chan struct{}
	peerHeightsUpdate    chan updatePeerHeightsMsg
	wg                   sync.WaitGroup
	quit                 chan struct{}
	timeSource           blockchain.MedianTimeSource
	services             wire.ServiceFlag
	utxoScanner          *UtxoScanner
	broadcaster          *pushtx.Broadcaster
	banStore             banman.Store

	// TODO: Add a map for more granular exclusion?
	mtxCFilter cfilterLock

	// filterGenMtx guards filterGen, which counts the rollbacks of the
	// filter headers. A filter query keeps or returns no filter once the
	// filter headers it read are rolled back, as it checked its filters
	// against filter headers that may have been wrong.
	filterGenMtx sync.Mutex
	filterGen    uint64

	userAgentName    string
	userAgentVersion string

	nameResolver func(string) ([]net.IP, error)
	dialer       func(net.Addr) (net.Conn, error)

	blocksOnly bool

	mempool *Mempool

	// mempoolRequests asks our peers for the transactions in their
	// mempools that RequestMempoolFilter asks for.
	mempoolRequests *mempoolRequester

	// mempoolIntervals learns of unconfirmed transactions from the script
	// filters one feed peer sends for each short interval of its mempool,
	// when we sync script filters.  It is nil for a service that syncs
	// regular filters, which hears of them from the filter of the whole
	// mempool and from announcements, and nil in blocks only mode.
	mempoolIntervals *mempoolIntervals

	// mempoolFeedMtx makes a change of the feed one step with the messages
	// that follow from it, as the peers' goroutines, the peer handler and
	// serveMempoolIntervals all make them.  It is held to change the feed
	// of mempoolIntervals and the fields below.  Peers must not be called
	// with it held, as the peer handler, which answers, takes it too.
	mempoolFeedMtx sync.Mutex

	// mempoolFeed is the feed peer of mempoolIntervals, or nil, txRelayOff
	// whether we told our peers not to announce transactions, which we do
	// once the feed has sent a filter, and mempoolPeers our peers by ID.
	mempoolFeed  atomic.Pointer[ServerPeer]
	txRelayOff   atomic.Bool
	mempoolPeers map[int32]*ServerPeer

	// broadcastTxs holds the hashes of the transactions SendTransaction was
	// given.  It has no lock in common with mempool, whose callbacks may
	// broadcast.
	broadcastTxs sync.Map

	// sendMessage queues a message for a peer.
	sendMessage func(sp *ServerPeer, msg wire.Message)

	proxy string

	broadcastTimeout time.Duration
}

// NewChainService returns a new chain service configured to connect to the
// bitcoin network type specified by chainParams.  Use start to begin syncing
// with peers.
func NewChainService(cfg Config) (*ChainService, error) {
	// Use the default broadcast timeout if a positive one isn't provided.
	if cfg.BroadcastTimeout <= 0 {
		cfg.BroadcastTimeout = pushtx.DefaultBroadcastTimeout
	}

	// First, we'll sort out the methods that we'll use to established
	// outbound TCP connections, as well as perform any DNS queries.
	//
	// If the dialler was specified, then we'll use that in place of the
	// default net.Dial function.
	var (
		nameResolver func(string) ([]net.IP, error)
		dialer       func(net.Addr) (net.Conn, error)
	)
	if cfg.Dialer != nil {
		dialer = cfg.Dialer
	} else {
		dialer = func(addr net.Addr) (net.Conn, error) {
			return net.DialTimeout(addr.Network(), addr.String(),
				ConnectTimeout)
		}
	}

	// Similarly, if the user specified as function to use for name
	// resolution, then we'll use that everywhere as well.
	if cfg.NameResolver != nil {
		nameResolver = cfg.NameResolver
	} else {
		nameResolver = net.LookupIP
	}

	// When creating the addr manager, we'll check to see if the user has
	// provided their own resolution function. If so, then we'll use that
	// instead as this may be proxying requests over an anonymizing
	// network.
	amgr := addrmgr.New(cfg.DataDir, nameResolver)

	s := ChainService{
		chainParams:       cfg.ChainParams,
		addrManager:       amgr,
		newPeers:          make(chan *ServerPeer, MaxPeers),
		donePeers:         make(chan *ServerPeer, MaxPeers),
		query:             make(chan interface{}),
		quit:              make(chan struct{}),
		firstPeerConnect:  make(chan struct{}),
		peerHeightsUpdate: make(chan updatePeerHeightsMsg),
		timeSource:        blockchain.NewMedianTime(),
		services:          Services,
		userAgentName:     UserAgentName,
		userAgentVersion:  UserAgentVersion,
		nameResolver:      nameResolver,
		dialer:            dialer,
		blocksOnly:        cfg.BlocksOnly,
		mempool:           NewMempool(),
		proxy:             cfg.Proxy,
		persistToDisk:     cfg.PersistToDisk,
		broadcastTimeout:  cfg.BroadcastTimeout,
	}

	// We set the queryPeers method to point to queryChainServicePeers,
	// passing a reference to the newly created ChainService.
	s.queryPeers = func(msg wire.Message, f func(*ServerPeer,
		wire.Message, chan<- struct{}), qo ...QueryOption) {
		queryChainServicePeers(&s, msg, f, qo...)
	}

	// We do the same for queryBatch.
	s.queryBatch = func(msgs []wire.Message, f func(*ServerPeer,
		wire.Message, wire.Message) bool, q <-chan struct{},
		qo ...QueryOption) {
		queryChainServiceBatch(&s, msgs, f, q, qo...)
	}

	var err error

	s.FilterDB, err = filterdb.New(cfg.Database, cfg.ChainParams)
	if err != nil {
		return nil, err
	}

	filterCacheSize := DefaultFilterCacheSize
	if cfg.FilterCacheSize != 0 {
		filterCacheSize = cfg.FilterCacheSize
	}
	s.FilterCache = lru.NewCache(filterCacheSize)

	blockCacheSize := DefaultBlockCacheSize
	if cfg.BlockCacheSize != 0 {
		blockCacheSize = cfg.BlockCacheSize
	}
	s.BlockCache = lru.NewCache(blockCacheSize)

	s.BlockHeaders, err = headerfs.NewBlockHeaderStore(
		cfg.DataDir, cfg.Database, &cfg.ChainParams,
	)
	if err != nil {
		return nil, err
	}
	s.dataDir, s.db = cfg.DataDir, cfg.Database

	// A service that fails to be made closes the header stores it opened,
	// whose files would otherwise stay open, and on Windows keep them from
	// being removed.
	made := false
	defer func() {
		if made {
			return
		}
		if closer, ok := s.BlockHeaders.(io.Closer); ok {
			_ = closer.Close()
		}
		if s.filterHeaders != nil {
			_ = s.filterHeaders.Close()
		}
	}()
	headerType, err := headerTypeOf(cfg.FilterType)
	if err != nil {
		return nil, err
	}
	s.filterType = cfg.FilterType
	s.filterHeaders, err = headerfs.NewFilterHeaderStore(
		cfg.DataDir, cfg.Database, headerType,
		&cfg.ChainParams, cfg.AssertFilterHeader,
	)
	if err != nil {
		return nil, err
	}
	if s.filterType == wire.GCSFilterScripts {
		s.ScriptFilterHeaders = s.filterHeaders
	} else {
		s.RegFilterHeaders = s.filterHeaders
	}

	bm, err := newBlockManager(&s, s.firstPeerConnect)
	if err != nil {
		return nil, err
	}
	s.blockManager = bm
	s.blockSubscriptionMgr = blockntfns.NewSubscriptionManager(s.blockManager)

	// Only setup a function to return new addresses to connect to when not
	// running in connect-only mode.  Private development networks are always in
	// connect-only mode since it is only intended to connect to specified peers
	// and actively avoid advertising and connecting to discovered peers in
	// order to prevent it from becoming a public test network.
	var newAddressFunc func() (net.Addr, error)
	if !isDevNetwork(s.chainParams.Net) {
		newAddressFunc = s.newAddress
	}

	cmgrCfg := &connmgr.Config{
		RetryDuration:  ConnectionRetryInterval,
		TargetOutbound: uint32(TargetOutbound),
		OnConnection:   s.outboundPeerConnected,
		Dial:           dialer,
	}
	if len(cfg.ConnectPeers) == 0 {
		cmgrCfg.GetNewAddress = newAddressFunc
	}

	// Create a connection manager.
	if MaxPeers < TargetOutbound {
		TargetOutbound = MaxPeers
	}
	cmgr, err := connmgr.New(cmgrCfg)
	if err != nil {
		return nil, err
	}
	s.connManager = cmgr

	// Start up persistent peers.
	permanentPeers := cfg.ConnectPeers
	if len(permanentPeers) == 0 {
		permanentPeers = cfg.AddPeers
	}
	for _, addr := range permanentPeers {
		tcpAddr, err := s.addrStringToNetAddr(addr)
		if err != nil {
			return nil, err
		}

		go s.connManager.Connect(&connmgr.ConnReq{
			Addr:      tcpAddr,
			Permanent: true,
		})
	}

	s.watchMempools(cfg.MempoolFetchFloor, func() bool {
		return s.blockManager.BlockHeadersSynced()
	}, time.Now)

	s.utxoScanner = NewUtxoScanner(&UtxoScannerConfig{
		BestSnapshot: s.BestBlock,
		GetBlockHash: s.GetBlockHash,
		GetBlock:     s.GetBlock,
		FilterType:   s.filterType,
		BlockFilterMatches: func(ro *rescanOptions,
			blockHash *chainhash.Hash) (bool, error) {

			return blockFilterMatches(
				&RescanChainSource{&s}, ro, blockHash,
			)
		},
	})

	s.broadcaster = pushtx.NewBroadcaster(&pushtx.Config{
		Broadcast: func(tx *wire.MsgTx) error {
			return s.sendTransaction(tx)
		},
		SubscribeBlocks: func() (*blockntfns.Subscription, error) {
			return s.blockSubscriptionMgr.NewSubscription(0)
		},
		RebroadcastInterval: pushtx.DefaultRebroadcastInterval,
	})

	s.banStore, err = banman.NewStore(cfg.Database)
	if err != nil {
		return nil, fmt.Errorf("unable to initialize ban store: %v", err)
	}

	made = true
	return &s, nil
}

// BestBlock retrieves the most recent block's height and hash where we
// have both the header and filter header ready.
func (s *ChainService) BestBlock() (*waddrmgr.BlockStamp, error) {
	bestHeader, bestHeight, err := s.BlockHeaders.ChainTip()
	if err != nil {
		return nil, err
	}

	_, filterHeight, err := s.filterHeaders.ChainTip()
	if err != nil {
		return nil, err
	}

	// Filter headers might lag behind block headers, so we can can fetch a
	// previous block header if the filter headers are not caught up.
	if filterHeight < bestHeight {
		bestHeight = filterHeight
		bestHeader, err = s.BlockHeaders.FetchHeaderByHeight(
			bestHeight,
		)
		if err != nil {
			return nil, err
		}
	}

	return &waddrmgr.BlockStamp{
		Height:    int32(bestHeight),
		Hash:      bestHeader.BlockHash(),
		Timestamp: bestHeader.Timestamp,
	}, nil
}

// GetBlockHash returns the block hash at the given height.
func (s *ChainService) GetBlockHash(height int64) (*chainhash.Hash, error) {
	header, err := s.BlockHeaders.FetchHeaderByHeight(uint32(height))
	if err != nil {
		return nil, err
	}
	hash := header.BlockHash()
	return &hash, err
}

// GetBlockHeader returns the block header for the given block hash, or an
// error if the hash doesn't exist or is unknown.
func (s *ChainService) GetBlockHeader(
	blockHash *chainhash.Hash) (*wire.BlockHeader, error) {
	header, _, err := s.BlockHeaders.FetchHeader(blockHash)
	return header, err
}

// GetBlockHeight gets the height of a block by its hash. An error is returned
// if the given block hash is unknown.
func (s *ChainService) GetBlockHeight(hash *chainhash.Hash) (int32, error) {
	_, height, err := s.BlockHeaders.FetchHeader(hash)
	if err != nil {
		return 0, err
	}
	return int32(height), nil
}

// BanPeer bans a peer due to a specific reason for a duration of BanDuration.
func (s *ChainService) BanPeer(addr string, reason banman.Reason) error {
	log.Warnf("Banning peer %v: duration=%v, reason=%v", addr, BanDuration,
		reason)

	ipNet, err := banman.ParseIPNet(addr, nil)
	if err != nil {
		return fmt.Errorf("unable to parse IP network for peer %v: %v", addr, err)
	}
	return s.banStore.BanIPNet(ipNet, reason, BanDuration)
}

// IsBanned returns true if the peer is banned, and false otherwise.
func (s *ChainService) IsBanned(addr string) bool {
	ipNet, err := banman.ParseIPNet(addr, nil)
	if err != nil {
		log.Errorf("Unable to parse IP network for peer %v: %v", addr,
			err)
		return false
	}
	banStatus, err := s.banStore.Status(ipNet)
	if err != nil {
		log.Errorf("Unable to determine ban status for peer %v: %v",
			addr, err)
		return false
	}

	// Log how much time left the peer will remain banned for, if any.
	if time.Now().Before(banStatus.Expiration) {
		log.Debugf("Peer %v is banned for another %v", addr, time.Until(banStatus.Expiration))
	}

	return banStatus.Banned
}

// AddPeer adds a new peer that has already been connected to the server.
func (s *ChainService) AddPeer(sp *ServerPeer) {
	select {
	case s.newPeers <- sp:
	case <-s.quit:
		return
	}
}

// AddBytesSent adds the passed number of bytes to the total bytes sent counter
// for the server.  It is safe for concurrent access.
func (s *ChainService) AddBytesSent(bytesSent uint64) {
	atomic.AddUint64(&s.bytesSent, bytesSent)
}

// AddBytesReceived adds the passed number of bytes to the total bytes received
// counter for the server.  It is safe for concurrent access.
func (s *ChainService) AddBytesReceived(bytesReceived uint64) {
	atomic.AddUint64(&s.bytesReceived, bytesReceived)
}

// NetTotals returns the sum of all bytes received and sent across the network
// for all peers.  It is safe for concurrent access.
func (s *ChainService) NetTotals() (uint64, uint64) {
	return atomic.LoadUint64(&s.bytesReceived),
		atomic.LoadUint64(&s.bytesSent)
}

// RegisterMempoolCallback registers a callback to be fired whenever a new transaction is
// received into the mempool
func (s *ChainService) RegisterMempoolCallback(onRecvTx func(tx *bchutil.Tx, block *btcjson.BlockDetails)) {
	s.mempool.RegisterCallback(onRecvTx)
}

// NotifyMempoolReceived registers addresses to receive a callback on when a transaction
// paying to them enters the mempool.
func (s *ChainService) NotifyMempoolReceived(addrs []bchutil.Address) {
	s.mempool.NotifyReceived(addrs)
}

// RequestMempoolFilter asks our peers for the transactions in their mempools
// that pay one of addrs or spend one of outPoints, such as those sent while we
// were stopped, which then reach the callbacks of the mempool as announced
// transactions do.  It asks once the block headers are synced, and again for
// everything asked for so far when we regain peers after having none, or when
// the process was suspended, as transactions sent meanwhile weren't announced
// to us.  It returns at once, and does nothing in blocks only mode.
func (s *ChainService) RequestMempoolFilter(addrs []bchutil.Address,
	outPoints []wire.OutPoint) {

	if s.blocksOnly {
		return
	}

	// A script filter holds the script of each output a transaction
	// spends, not the outpoint, and a wallet's outpoints pay its own
	// addresses, which are watched already.
	if s.filterType == wire.GCSFilterScripts {
		entries := make([][]byte, 0, len(addrs))
		for _, addr := range addrs {
			script, err := txscript.PayToAddrScript(addr)
			if err != nil {
				log.Errorf("Unable to watch %v in the mempool: %v", addr,
					err)
				continue
			}
			key := builder.ScriptKey(script)
			entries = append(entries, key[:])
		}
		s.mempoolRequests.request(entries)
		return
	}

	// The filter of a mempool holds the scripts that its transactions pay
	// and the outpoints that they spend.
	entries := make([][]byte, 0, len(addrs)+len(outPoints))
	for _, addr := range addrs {
		script, err := txscript.PayToAddrScript(addr)
		if err != nil {
			log.Errorf("Unable to watch %v in the mempool: %v", addr,
				err)
			continue
		}
		entries = append(entries, script)
	}
	for i := range outPoints {
		var buf bytes.Buffer
		if err := outPoints[i].Serialize(&buf); err != nil {
			log.Errorf("Unable to watch %v in the mempool: %v",
				outPoints[i], err)
			continue
		}
		entries = append(entries, buf.Bytes())
	}
	s.mempoolRequests.request(entries)
}

// rollBackToHeight rolls back all blocks until it hits the specified height.
// It sends notifications along the way.
func (s *ChainService) rollBackToHeight(height uint32) (*waddrmgr.BlockStamp, error) {
	header, headerHeight, err := s.BlockHeaders.ChainTip()
	if err != nil {
		return nil, err
	}
	bs := &waddrmgr.BlockStamp{
		Height:    int32(headerHeight),
		Hash:      header.BlockHash(),
		Timestamp: header.Timestamp,
	}

	_, regHeight, err := s.filterHeaders.ChainTip()
	if err != nil {
		return nil, err
	}

	// The headers of the filter type we don't sync share the index of the
	// blocks, whose entries for the blocks rolled back are deleted, so
	// their tip is rolled back too, or their store couldn't be opened
	// again. If they can't be opened or rolled back, their file is removed
	// so the next start syncs them anew.
	other, otherType, otherHeight := s.otherFilterHeaders()
	defer func() {
		if other != nil {
			_ = other.Close()
		}
	}()

	for uint32(bs.Height) > height {
		header, headerHeight, err := s.BlockHeaders.FetchHeader(&bs.Hash)
		if err != nil {
			return nil, err
		}

		newTip := &header.PrevBlock

		if other != nil && uint32(bs.Height) <= otherHeight {
			otherTip, err := other.RollbackLastBlock(newTip)
			if err != nil {
				log.Warnf("Unable to roll back the filter "+
					"headers of the type we don't sync, "+
					"removing them: %v", err)
				_ = other.Close()
				other = nil
				if rmErr := headerfs.RemoveFilterHeaderStore(
					s.dataDir, otherType,
				); rmErr != nil {
					log.Warnf("Unable to remove the "+
						"filter headers of the type "+
						"we don't sync: %v", rmErr)
				}
			} else {
				otherHeight = uint32(otherTip.Height)
			}
		}

		// Only roll back filter headers if they've caught up this far.
		if uint32(bs.Height) <= regHeight {
			newFilterTip, err := s.filterHeaders.RollbackLastBlock(newTip)
			if err != nil {
				return nil, err
			}
			regHeight = uint32(newFilterTip.Height)

			// The block manager keeps the tip of the filter headers
			// too, which would otherwise stay at the block rolled
			// back until filter headers are written again, and new
			// block subscribers would be handed the blocks up to
			// its height, whose filter headers we don't have.
			s.blockManager.setFilterHeaderTip(regHeight, *newTip)
		}

		bs, err = s.BlockHeaders.RollbackLastBlock()
		if err != nil {
			return nil, err
		}

		// Notifications are asynchronous, so we include the previous
		// header in the disconnected notification in case we're rolling
		// back farther and the notification subscriber needs it but
		// can't read it before it's deleted from the store.
		prevHeader, _, err := s.BlockHeaders.FetchHeader(newTip)
		if err != nil {
			return nil, err
		}

		// Now we send the block disconnected notifications.
		s.blockManager.onBlockDisconnected(
			*header, headerHeight, *prevHeader,
		)
	}
	return bs, nil
}

// peerHandler is used to handle peer operations such as adding and removing
// peers to and from the server, banning peers, and broadcasting messages to
// peers.  It must be run in a goroutine.
func (s *ChainService) peerHandler() {
	state := &peerState{
		persistentPeers: make(map[int32]*ServerPeer),
		outboundPeers:   make(map[int32]*ServerPeer),
		outboundGroups:  make(map[string]int),
	}

	if !DisableDNSSeed {
		// Add peers discovered through DNS to the address manager.
		connmgr.SeedFromDNS(&s.chainParams, RequiredServices,
			s.nameResolver, func(addrs []*wire.NetAddress) {
				var validAddrs []*wire.NetAddressV2
				for _, addr := range addrs {
					addr.Services = RequiredServices

					validAddrs = append(validAddrs,
						wire.NetAddressV2FromLegacy(addr))
				}

				if len(validAddrs) == 0 {
					return
				}

				// Bitcoind uses a lookup of the dns seeder
				// here. This is rather strange since the
				// values looked up by the DNS seed lookups
				// will vary quite a lot.  to replicate this
				// behaviour we put all addresses as having
				// come from the first one.
				s.addrManager.AddAddresses(
					validAddrs, validAddrs[0],
				)
			})
	}

out:
	for {
		select {
		// New peers connected to the server.
		case p := <-s.newPeers:
			s.handleAddPeerMsg(state, p)

		// Disconnected peers.
		case p := <-s.donePeers:
			s.handleDonePeerMsg(state, p)

		// Block accepted in mainchain or orphan, update peer height.
		case umsg := <-s.peerHeightsUpdate:
			s.handleUpdatePeerHeights(state, umsg)

		case qmsg := <-s.query:
			s.handleQuery(state, qmsg)

		case <-s.quit:
			// Disconnect all peers on server shutdown.
			state.forAllPeers(func(sp *ServerPeer) {
				log.Tracef("Shutdown peer %s", sp)
				sp.Disconnect()
			})
			break out
		}
	}

	// Drain channels before exiting so nothing is left waiting around
	// to send.
cleanup:
	for {
		select {
		case <-s.newPeers:
		case <-s.donePeers:
		case <-s.peerHeightsUpdate:
		case <-s.query:
		default:
			break cleanup
		}
	}
	s.wg.Done()
	log.Tracef("Peer handler done")
}

// addrStringToNetAddr takes an address in the form of 'host:port' or 'host'
// and returns a net.Addr which maps to the original address with any host
// names resolved to IP addresses and a default port added, if not specified,
// from the ChainService's network parameters.
func (s *ChainService) addrStringToNetAddr(addr string) (net.Addr, error) {
	host, strPort, err := net.SplitHostPort(addr)
	if err != nil {
		switch err.(type) {
		case *net.AddrError:
			host = addr
			strPort = s.ChainParams().DefaultPort
		default:
			return nil, err
		}
	}

	// Attempt to look up an IP address associated with the parsed host.
	ips, err := s.nameResolver(host)
	if err != nil {
		return nil, err
	}

	if len(ips) == 0 {
		return nil, fmt.Errorf("no addresses found for %s", host)
	}

	port, err := strconv.Atoi(strPort)
	if err != nil {
		return nil, err
	}

	return &net.TCPAddr{
		IP:   ips[0],
		Port: port,
	}, nil
}

// handleUpdatePeerHeight updates the heights of all peers who were known to
// announce a block we recently accepted.
func (s *ChainService) handleUpdatePeerHeights(state *peerState, umsg updatePeerHeightsMsg) {
	state.forAllPeers(func(sp *ServerPeer) {
		// The origin peer should already have the updated height.
		if sp == umsg.originPeer {
			return
		}

		// This is a pointer to the underlying memory which doesn't
		// change.
		latestBlkHash := sp.LastAnnouncedBlock()

		// Skip this peer if it hasn't recently announced any new blocks.
		if latestBlkHash == nil {
			return
		}

		// If the peer has recently announced a block, and this block
		// matches our newly accepted block, then update their block
		// height.
		if *latestBlkHash == *umsg.newHash {
			sp.UpdateLastBlockHeight(umsg.newHeight)
			sp.UpdateLastAnnouncedBlock(nil)
		}
	})
}

// handleAddPeerMsg deals with adding new peers.  It is invoked from the
// peerHandler goroutine.
func (s *ChainService) handleAddPeerMsg(state *peerState, sp *ServerPeer) bool {
	if sp == nil || !sp.Connected() {
		return false
	}

	// Ignore new peers if we're shutting down.
	if atomic.LoadInt32(&s.shutdown) != 0 {
		log.Infof("New peer %s ignored - server is shutting down", sp)
		sp.Disconnect()
		return false
	}

	// Disconnect banned peers.
	if s.IsBanned(sp.Addr()) {
		sp.Disconnect()
		return false
	}

	// TODO: Check for max peers from a single IP.

	// Limit max number of total peers.
	if state.Count() >= MaxPeers {
		log.Infof("Max peers reached [%d] - disconnecting peer %s",
			MaxPeers, sp)
		sp.Disconnect()
		// TODO: how to handle permanent peers here?
		// they should be rescheduled.
		return false
	}

	// Add the new peer and start it.  When it's our only one, we had lost
	// all peers, and with them the transactions announced meanwhile, so
	// we'll ask for the mempool again.
	log.Debugf("New peer %s", sp)
	if state.Count() == 0 && s.mempoolRequests != nil {
		s.mempoolRequests.want()
	}
	state.outboundGroups[addrmgr.GroupKey(sp.NA())]++
	if sp.persistent {
		state.persistentPeers[sp.ID()] = sp
	} else {
		state.outboundPeers[sp.ID()] = sp
	}

	// Close firstPeerConnect channel so blockManager will be notified.
	if s.firstPeerConnect != nil {
		close(s.firstPeerConnect)
		s.firstPeerConnect = nil
	}

	// Update the address' last seen time if the peer has acknowledged our
	// version and has sent us its version as well.
	if sp.VerAckReceived() && sp.VersionKnown() && sp.NA() != nil {
		s.addrManager.Connected(sp.NA())
	}

	// Signal the block manager this peer is a new sync candidate.
	s.blockManager.NewPeer(sp)

	// A peer that doesn't serve the script filters we sync is of no use.
	if s.filterType == wire.GCSFilterScripts {
		go s.probeScriptFilters(sp)
	}

	// Only the feed is asked for interval filters.  The first peer we have
	// becomes the feed.  Another peer is not asked, so it never sees which
	// intervals we download.
	s.offerMempoolFeed(sp)

	// Update the address manager and request known addresses from the
	// remote peer for outbound connections. This is skipped when running on
	// a development network since it is only intended to connect to
	// specified peers and actively avoids advertising and connecting to
	// discovered peers.
	if !isDevNetwork(s.chainParams.Net) {
		// Request known addresses if the server address manager needs
		// more and the peer has a protocol version new enough to
		// include a timestamp with addresses.
		hasTimestamp := sp.ProtocolVersion() >= wire.NetAddressTimeVersion
		if s.addrManager.NeedMoreAddresses() && hasTimestamp {
			sp.QueueMessage(wire.NewMsgGetAddr(), nil)
		}

		// Add the address to the addr manager anew, and also mark it as
		// a good address.
		s.addrManager.AddAddresses([]*wire.NetAddressV2{sp.NA()}, sp.NA())
		s.addrManager.Good(sp.NA())
	}

	return true
}

// handleDonePeerMsg deals with peers that have signalled they are done.  It is
// invoked from the peerHandler goroutine.
func (s *ChainService) handleDonePeerMsg(state *peerState, sp *ServerPeer) {
	var list map[int32]*ServerPeer
	if sp.persistent {
		list = state.persistentPeers
	} else {
		list = state.outboundPeers
	}
	if _, ok := list[sp.ID()]; ok {
		if !sp.Inbound() && sp.VersionKnown() {
			state.outboundGroups[addrmgr.GroupKey(sp.NA())]--
		}
		if !sp.Inbound() && sp.connReq != nil {
			s.connManager.Disconnect(sp.connReq.ID())
		}
		delete(list, sp.ID())
		log.Debugf("Removed peer %s", sp)
		s.doneMempoolFeed(sp)
		return
	}

	if sp.connReq != nil {
		// If the peer has been banned, we'll remove the connection
		// request from the manager to ensure we don't reconnect again.
		// Otherwise, we'll just simply disconnect.
		if s.IsBanned(sp.connReq.Addr.String()) {
			s.connManager.Remove(sp.connReq.ID())
		} else {
			s.connManager.Disconnect(sp.connReq.ID())
		}
	}

	// If we get here it means that either we didn't know about the peer
	// or we purposefully deleted it.  A peer removed by a disconnect
	// request never reaches the delete above.  If it was the feed, its
	// intervals still go.
	s.doneMempoolFeed(sp)
}

// doneMempoolFeed forgets a peer that is done.  When it was the feed, its
// intervals are dropped, another connected peer is asked to send interval
// filters, and the filter of the whole mempool is asked for again, so
// transactions admitted during the change are found.
func (s *ChainService) doneMempoolFeed(sp *ServerPeer) {
	m := s.mempoolIntervals
	if m == nil || sp == nil {
		return
	}
	s.mempoolFeedMtx.Lock()
	defer s.mempoolFeedMtx.Unlock()
	delete(s.mempoolPeers, sp.ID())
	next, gone := m.feedGone(sp.ID(), s.connectedMempoolPeers())
	if !gone {
		return
	}
	if next == noFeed {
		log.Debugf("Peer %s was the mempool interval feed, and no peer is left", sp)
	}
	s.useMempoolFeed(next)
}

// offerMempoolFeed takes a new peer as the feed when there is none, and tells
// it not to announce transactions once a feed has sent filters.
func (s *ChainService) offerMempoolFeed(sp *ServerPeer) {
	m := s.mempoolIntervals
	if m == nil {
		return
	}
	s.mempoolFeedMtx.Lock()
	defer s.mempoolFeedMtx.Unlock()
	if s.mempoolPeers == nil {
		s.mempoolPeers = make(map[int32]*ServerPeer)
	}
	s.mempoolPeers[sp.ID()] = sp
	if m.offer(sp.ID()) {
		s.mempoolFeed.Store(sp)
		log.Debugf("Peer %s is the mempool interval feed", sp)
		s.sendMessage(sp, wire.NewMsgSendMpFilter(wire.GCSFilterScripts))
	}
	if s.txRelayOff.Load() {
		s.sendMessage(sp, wire.NewMsgFeeFilter(bchutil.MaxSatoshi))
	}
}

// connectedMempoolPeers returns the IDs of the peers that can be the feed.  It
// is called with mempoolFeedMtx held.
func (s *ChainService) connectedMempoolPeers() []int32 {
	ids := make([]int32, 0, len(s.mempoolPeers))
	for id, sp := range s.mempoolPeers {
		if sp.Connected() {
			ids = append(ids, id)
		}
	}
	return ids
}

// useMempoolFeed makes the peer with the given ID the feed, or no peer for
// noFeed, after mempoolIntervals took it: asks it to send interval filters, has
// peers announce transactions again until it has sent one, and asks again for
// the filter of the whole mempool so transactions admitted during the change
// are found.  It is called with mempoolFeedMtx held.
func (s *ChainService) useMempoolFeed(id int32) {
	feed := s.mempoolPeers[id]
	s.mempoolFeed.Store(feed)
	if feed != nil {
		log.Debugf("Peer %s is the mempool interval feed", feed)
		s.sendMessage(feed, wire.NewMsgSendMpFilter(wire.GCSFilterScripts))
	}
	s.syncTxRelay()
	if s.mempoolRequests != nil {
		s.mempoolRequests.want()
	}
}

// syncTxRelay tells peers to announce transactions to us, or not to, when that
// changed: they needn't once the feed has sent the filter of an interval,
// which shows that it serves them.  Until then they do, as on regular filters,
// so that a feed that doesn't serve them leaves us hearing of payments all
// the same.  The relay flag of the version message can't change once sent,
// so a fee filter above any fee turns announcements off, and one of zero on.
// It is called with mempoolFeedMtx held.
func (s *ChainService) syncTxRelay() {
	off := s.mempoolIntervals.relayOff()
	if s.txRelayOff.Swap(off) == off {
		return
	}
	fee := int64(0)
	if off {
		fee = bchutil.MaxSatoshi
		log.Debugf("The mempool interval feed sends filters; peers needn't " +
			"announce transactions")
	} else {
		log.Debugf("The mempool interval feed hasn't sent filters lately; " +
			"peers announce transactions")
	}
	for _, sp := range s.mempoolPeers {
		s.sendMessage(sp, wire.NewMsgFeeFilter(fee))
	}
}

// askMempool asks a peer for the transactions in its mempool.  A node leaves
// those that don't pass our fee filter out of its answer, so a filter that turns
// announcements off is lifted for the request.  Only bchd serves the filter of
// its mempool, which is asked for first, and it handles our messages one by one,
// so the fee filter can be set again at once.
func (s *ChainService) askMempool(sp *ServerPeer) {
	s.mempoolFeedMtx.Lock()
	defer s.mempoolFeedMtx.Unlock()
	if m := s.mempoolIntervals; m != nil {
		m.askedMempool(sp.ID())
	}
	off := s.txRelayOff.Load()
	if off {
		s.sendMessage(sp, wire.NewMsgFeeFilter(0))
	}
	s.sendMessage(sp, wire.NewMsgMemPool())
	if off {
		s.sendMessage(sp, wire.NewMsgFeeFilter(bchutil.MaxSatoshi))
	}
}

// disconnectPeer attempts to drop the connection of a tageted peer in the
// passed peer list. Targets are identified via usage of the passed
// `compareFunc`, which should return `true` if the passed peer is the target
// peer. This function returns true on success and false if the peer is unable
// to be located. If the peer is found, and the passed callback: `whenFound'
// isn't nil, we call it with the peer as the argument before it is removed
// from the peerList, and is disconnected from the server.
func disconnectPeer(peerList map[int32]*ServerPeer,
	compareFunc func(*ServerPeer) bool, whenFound func(*ServerPeer)) bool {

	for addr, peer := range peerList {
		if compareFunc(peer) {
			if whenFound != nil {
				whenFound(peer)
			}

			// This is ok because we are not continuing
			// to iterate so won't corrupt the loop.
			delete(peerList, addr)
			peer.Disconnect()
			return true
		}
	}
	return false
}

// SendTransaction broadcasts the transaction to all currently active peers so
// it can be propagated to other nodes and eventually mined. An error won't be
// returned if the transaction already exists within the mempool. Any
// transaction broadcast through this method will be rebroadcast upon every
// change of the tip of the chain.
func (s *ChainService) SendTransaction(tx *wire.MsgTx) error {
	s.broadcastTxs.Store(tx.TxHash(), struct{}{})

	// TODO(roasbeef): pipe through querying interface
	return s.broadcaster.Broadcast(tx)
}

// newPeerConfig returns the configuration for the given ServerPeer.
func newPeerConfig(sp *ServerPeer) *peer.Config {
	return &peer.Config{
		Listeners: peer.MessageListeners{
			OnVersion:   sp.OnVersion,
			OnVerAck:    sp.OnVerAck,
			OnInv:       sp.OnInv,
			OnHeaders:   sp.OnHeaders,
			OnReject:    sp.OnReject,
			OnFeeFilter: sp.OnFeeFilter,
			OnAddr:      sp.OnAddr,
			OnRead:      sp.OnRead,
			OnWrite:     sp.OnWrite,
			OnTx:        sp.OnTx,
			OnMpFilter:  sp.OnMpFilter,
			OnMpTxs:     sp.OnMpTxs,
			OnNotFound:  sp.OnNotFound,
		},
		NewestBlock:      sp.newestBlock,
		HostToNetAddress: sp.server.addrManager.HostToNetAddress,
		UserAgentName:    sp.server.userAgentName,
		UserAgentVersion: sp.server.userAgentVersion,
		ChainParams:      &sp.server.chainParams,
		Services:         sp.server.services,
		ProtocolVersion:  wire.FeeFilterVersion,
		// On script filters peers announce transactions too, until a
		// feed has sent the filter of an interval; then a fee filter
		// turns that off.
		DisableRelayTx: sp.server.blocksOnly,
		Proxy:          sp.server.proxy,
	}
}

// newAddress picks the address of a peer to connect to from the address
// manager and marks the attempt to connect to it, as bchd's server does.
// Marking it only once a connection was made left an address that can't be
// reached looking untried, so it came before the peers tried in the last 10
// minutes, such as the one used before a restart, and the service could go
// minutes without a peer.
func (s *ChainService) newAddress() (net.Addr, error) {
	// Gather our set of currently connected peers to avoid
	// connecting to them again.
	connectedPeers := make(map[string]struct{})
	for _, peer := range s.Peers() {
		peerAddr := addrmgr.NetAddressKey(peer.NA())
		connectedPeers[peerAddr] = struct{}{}
	}

	for tries := 0; tries < 100; tries++ {
		addr := s.addrManager.GetAddress()
		if addr == nil {
			break
		}

		// Ignore peers that we've already banned.
		addrString := addrmgr.NetAddressKey(addr.NetAddress())
		if s.IsBanned(addrString) {
			log.Debugf("Ignoring banned peer: %v", addrString)
			continue
		}

		// Skip any addresses that correspond to our set
		// of currently connected peers.
		if _, ok := connectedPeers[addrString]; ok {
			continue
		}

		// The peer behind this address should support
		// all of our required services.
		if addr.Services()&RequiredServices != RequiredServices {
			continue
		}

		// Address will not be invalid, local or unroutable
		// because addrmanager rejects those on addition.
		// Just check that we don't already have an address
		// in the same group so that we are not connecting
		// to the same network segment at the expense of
		// others.
		key := addrmgr.GroupKey(addr.NetAddress())
		if s.OutboundGroupCount(key) != 0 {
			continue
		}

		// Only allow an address attempted in the last 10 minutes
		// after 30 failed tries, unless the attempt succeeded: the
		// peer just lost, as to a network change, is the best one to
		// connect to again, and often the only one that serves
		// filters.
		if tries < 30 && time.Since(addr.LastAttempt()) < 10*time.Minute &&
			addr.LastSuccess().Before(addr.LastAttempt()) {
			continue
		}

		// allow nondefault ports after 50 failed tries.
		if tries < 50 && fmt.Sprintf("%d", addr.NetAddress().Port) !=
			s.chainParams.DefaultPort {
			continue
		}

		// Mark the attempt before dialing, so that an address that
		// can't be reached counts as tried.
		s.addrManager.Attempt(addr.NetAddress())

		return s.addrStringToNetAddr(addrString)
	}

	return nil, errors.New("no valid connect address")
}

// outboundPeerConnected is invoked by the connection manager when a new
// outbound connection is established.  It initializes a new outbound server
// peer instance and associates it with the relevant state such as the
// connection request instance and the connection itself.
func (s *ChainService) outboundPeerConnected(c *connmgr.ConnReq, conn net.Conn) {
	// If the peer is banned, then we'll disconnect them.
	peerAddr := c.Addr.String()
	if s.IsBanned(peerAddr) {
		// Remove will end up closing the connection.
		s.connManager.Remove(c.ID())
		return
	}

	// If we're already connected to this peer, then we'll close out the new
	// connection and keep the old.
	if s.PeerByAddr(peerAddr) != nil {
		_ = conn.Close()
		return
	}

	sp := newServerPeer(s, c.Permanent)
	p, err := peer.NewOutboundPeer(newPeerConfig(sp), peerAddr)
	if err != nil {
		log.Debugf("Cannot create outbound peer %s: %s", c.Addr, err)
		s.connManager.Disconnect(c.ID())
		return
	}
	sp.Peer = p
	sp.connReq = c
	sp.associate(conn)
	go s.peerDoneHandler(sp)
}

// countingConn is a connection that counts the bytes read from it, and keeps
// when it last gave one.
type countingConn struct {
	net.Conn
	read *atomic.Uint64
	last *atomic.Int64
}

func (c countingConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.read.Add(uint64(n))
		c.last.Store(time.Now().UnixNano())
	}
	return n, err
}

// associate gives the peer its connection, counting the bytes it reads.
func (sp *ServerPeer) associate(conn net.Conn) {
	sp.lastRead.Store(time.Now().UnixNano())
	sp.AssociateConnection(countingConn{Conn: conn, read: &sp.bytesIn, last: &sp.lastRead})
}

// triedSilently takes a query try of the peer that timed out, the bytes it had
// read when it was asked, and the try's timeout.  A peer that sent nothing in
// the try, nor for maxSilentQueryTries timeouts, is disconnected, as its
// connection is most likely gone, as when a phone moves between networks,
// which nothing else notices until the peer's idle timeout of 5 minutes.  It
// goes by the time the peer was silent, not by the tries, so that queries
// that time out on it at once, as for what it doesn't have yet, count once.
func (sp *ServerPeer) triedSilently(bytesAtAsk uint64, timeout time.Duration) {
	if sp.bytesIn.Load() != bytesAtAsk {
		return
	}
	silent := time.Since(time.Unix(0, sp.lastRead.Load()))
	if silent < maxSilentQueryTries*timeout {
		return
	}
	log.Warnf("Peer %s sent nothing for %v, over %d query timeouts -- "+
		"disconnecting", sp, silent.Round(time.Second), maxSilentQueryTries)
	sp.Disconnect()
}

// peerDoneHandler handles peer disconnects by notifiying the server that it's
// done along with other performing other desirable cleanup.
func (s *ChainService) peerDoneHandler(sp *ServerPeer) {
	sp.WaitForDisconnect()

	select {
	case s.donePeers <- sp:
	case <-s.quit:
		return
	}

	// Only tell block manager we are gone if we ever told it we existed.
	if sp.VersionKnown() {
		s.blockManager.DonePeer(sp)
	}
	close(sp.quit)
}

// UpdatePeerHeights updates the heights of all peers who have have announced
// the latest connected main chain block, or a recognized orphan. These height
// updates allow us to dynamically refresh peer heights, ensuring sync peer
// selection has access to the latest block heights for each peer.
func (s *ChainService) UpdatePeerHeights(latestBlkHash *chainhash.Hash,
	latestHeight int32, updateSource *ServerPeer) {

	select {
	case s.peerHeightsUpdate <- updatePeerHeightsMsg{
		newHash:    latestBlkHash,
		newHeight:  latestHeight,
		originPeer: updateSource,
	}:
	case <-s.quit:
		return
	}
}

// otherFilterHeaders opens the store of the filter headers of the type we
// don't sync, when one was made in our data directory, and returns it with
// its tip's height, or nil when there is none or it can't be opened.
func (s *ChainService) otherFilterHeaders() (*headerfs.FilterHeaderStore,
	headerfs.HeaderType, uint32) {

	otherType := headerfs.ScriptFilter
	if s.filterType == wire.GCSFilterScripts {
		otherType = headerfs.RegularFilter
	}
	if s.db == nil {
		return nil, otherType, 0
	}
	exists, err := headerfs.FilterHeaderStoreExists(s.dataDir, otherType)
	if err != nil || !exists {
		return nil, otherType, 0
	}
	store, err := headerfs.NewFilterHeaderStore(
		s.dataDir, s.db, otherType, &s.chainParams, nil,
	)
	if err != nil {
		log.Warnf("Unable to open the filter headers of the type we "+
			"don't sync to roll them back, removing them: %v", err)
		if rmErr := headerfs.RemoveFilterHeaderStore(
			s.dataDir, otherType,
		); rmErr != nil {
			log.Warnf("Unable to remove the filter headers of "+
				"the type we don't sync: %v", rmErr)
		}
		return nil, otherType, 0
	}
	_, height, err := store.ChainTip()
	if err != nil {
		log.Warnf("Unable to read the tip of the filter headers of "+
			"the type we don't sync, removing them: %v", err)
		_ = store.Close()
		if rmErr := headerfs.RemoveFilterHeaderStore(
			s.dataDir, otherType,
		); rmErr != nil {
			log.Warnf("Unable to remove the filter headers of "+
				"the type we don't sync: %v", rmErr)
		}
		return nil, otherType, 0
	}
	return store, otherType, height
}

// ChainParams returns a copy of the ChainService's chaincfg.Params.
func (s *ChainService) ChainParams() chaincfg.Params {
	return s.chainParams
}

// Start begins connecting to peers and syncing the blockchain.
func (s *ChainService) Start() error {
	// Already started?
	if atomic.AddInt32(&s.started, 1) != 1 {
		return nil
	}

	// Start the address manager and block manager, both of which are
	// needed by peers.
	s.addrManager.Start()
	s.blockManager.Start()
	s.blockSubscriptionMgr.Start()

	_ = s.utxoScanner.Start()

	if err := s.broadcaster.Start(); err != nil {
		return fmt.Errorf("unable to start transaction broadcaster: %v",
			err)
	}

	go s.connManager.Start()

	// Start the peer handler which in turn starts the address and block
	// managers.
	s.wg.Add(1)
	go s.peerHandler()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.mempoolRequests.run()
	}()

	// Regular filters and blocks only mode have no interval feed, so they
	// grow no goroutine here.
	if s.mempoolIntervals != nil {
		s.wg.Add(1)
		go s.serveMempoolIntervals()
	}

	return nil
}

// Stop gracefully shuts down the server by stopping and disconnecting all
// peers and the main listener.
func (s *ChainService) Stop() error {
	// Make sure this only happens once.
	if atomic.AddInt32(&s.shutdown, 1) != 1 {
		return nil
	}

	s.connManager.Stop()
	s.broadcaster.Stop()
	_ = s.utxoScanner.Stop()
	s.blockSubscriptionMgr.Stop()
	_ = s.blockManager.Stop()
	_ = s.addrManager.Stop()

	// Signal the remaining goroutines to quit.
	close(s.quit)
	s.wg.Wait()

	// Close the header files now that nothing uses them, so that a
	// process that starts another ChainService on the same data directory
	// does not keep them open.
	if closer, ok := s.BlockHeaders.(io.Closer); ok {
		if err := closer.Close(); err != nil {
			log.Errorf("Unable to close block header store: %v", err)
		}
	}
	if s.filterHeaders != nil {
		if err := s.filterHeaders.Close(); err != nil {
			log.Errorf("Unable to close filter header store: %v", err)
		}
	}
	return nil
}

// IsCurrent lets the caller know whether the chain service's block manager
// thinks its view of the network is current.
func (s *ChainService) IsCurrent() bool {
	return s.blockManager.IsFullySynced()
}

// PeerByAddr lets the caller look up a peer address in the service's peer
// table, if connected to that peer address.
func (s *ChainService) PeerByAddr(addr string) *ServerPeer {
	for _, peer := range s.Peers() {
		if peer.Addr() == addr {
			return peer
		}
	}
	return nil
}

// RescanChainSource is a wrapper type around the ChainService struct that will
// be used to satisfy the rescan.ChainSource interface.
type RescanChainSource struct {
	*ChainService
}

// A compile-time check to ensure that RescanChainSource implements the
// rescan.ChainSource interface.
var _ ChainSource = (*RescanChainSource)(nil)

// GetBlockHeaderByHeight returns the header of the block with the given height.
func (s *RescanChainSource) GetBlockHeaderByHeight(
	height uint32) (*wire.BlockHeader, error) {
	return s.BlockHeaders.FetchHeaderByHeight(height)
}

// GetBlockHeader returns the header of the block with the given hash.
func (s *RescanChainSource) GetBlockHeader(
	hash *chainhash.Hash) (*wire.BlockHeader, uint32, error) {
	return s.BlockHeaders.FetchHeader(hash)
}

// GetFilterHeaderByHeight returns the filter header of the block with the given
// height.
func (s *RescanChainSource) GetFilterHeaderByHeight(
	height uint32) (*chainhash.Hash, error) {
	return s.filterHeaders.FetchHeaderByHeight(height)
}

// Subscribe returns a block subscription that delivers block notifications in
// order. The bestHeight parameter can be used to signal that a backlog of
// notifications should be delivered from this height. When providing a height
// of 0, a backlog will not be delivered.
func (s *RescanChainSource) Subscribe(
	bestHeight uint32) (*blockntfns.Subscription, error) {
	return s.blockSubscriptionMgr.NewSubscription(bestHeight)
}

// SubscribeFilterHeaderRollbacks returns a channel that receives the height the
// filter headers were rolled back to each time a repair finds that they were
// wrong above it, along with a function that cancels the subscription. The
// channel holds the lowest height that it hasn't delivered yet, and starts with
// the lowest height the filter headers were rolled back to before, if they
// were.
func (s *RescanChainSource) SubscribeFilterHeaderRollbacks() (<-chan uint32,
	func()) {

	return s.blockManager.subscribeFilterHeaderRollbacks()
}
