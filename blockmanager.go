// NOTE: THIS API IS UNSTABLE RIGHT NOW AND WILL GO MOSTLY PRIVATE SOON.

package neutrino

import (
	"bytes"
	"container/list"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gcash/neutrino/banman"
	"github.com/gcash/neutrino/blockntfns"
	"github.com/gcash/neutrino/chainsync"

	"github.com/gcash/bchd/blockchain"
	"github.com/gcash/bchd/chaincfg"
	"github.com/gcash/bchd/chaincfg/chainhash"
	"github.com/gcash/bchd/wire"
	"github.com/gcash/bchutil"
	"github.com/gcash/bchutil/gcs"
	"github.com/gcash/bchutil/gcs/builder"
	"github.com/gcash/neutrino/cache"
	"github.com/gcash/neutrino/headerfs"
	"github.com/gcash/neutrino/headerlist"
)

const (
	// numMaxMemHeaders is the max number of headers to store in memory for
	// a particular peer. By bounding this value, we're able to closely
	// control our effective memory usage during initial sync and re-org
	// handling. This value should be set a "sane" re-org size, such that
	// we're able to properly handle re-orgs in size strictly less than
	// this value.
	numMaxMemHeaders = 10000

	// retryTimeout is the time we'll wait between failed queries to fetch
	// filter checkpoints and headers.
	retryTimeout = 3 * time.Second

	// filterRepairBackoff is how long we'll wait after a repair of the
	// filter headers that couldn't settle whether they're right before we
	// take another request for one.
	filterRepairBackoff = time.Minute

	// filterRollbackBatchSize is the number of filters we'll drop from the
	// filter database in each transaction when rolling back the filter
	// headers.
	filterRollbackBatchSize = 2000

	// maxCFCheckptsPerQuery is the maximum number of filter header
	// checkpoints we can query for within a single message over the wire.
	maxCFCheckptsPerQuery = wire.MaxCFHeadersPerMsg / wire.CFCheckptInterval

	// difficultyAdjustmentWindow is the size of the window used by the DAA adjustment
	// algorithm when calculating the current difficulty. The algorithm requires fetching
	// a 'suitable' block out of blocks n-144, n-145, and n-146. We set this value equal
	// to n-144 as that is the first of the three candidate blocks and we will use it
	// to fetch the previous two.
	difficultyAdjustmentWindow = 144
)

// errHeaderTooNew is what checkHeaderSanity returns for a header that breaks no
// rule but the one on how far ahead of our clock its time may be, so that it may
// be valid later, and the peer that sent it isn't at fault if our clock is slow.
var errHeaderTooNew = errors.New("block timestamp is too far in the future")

// filterStoreLookup
//
//nolint:unused // retained for future use.
type filterStoreLookup func(*ChainService) *headerfs.FilterHeaderStore

var (
	// filterTypes is a map of filter types to synchronize to a lookup
	// function for the service's store for that filter type.
	//
	//nolint:unused // retained for future use.
	filterTypes = map[wire.FilterType]filterStoreLookup{
		wire.GCSFilterRegular: func(
			s *ChainService) *headerfs.FilterHeaderStore {

			return s.RegFilterHeaders
		},
	}
)

// zeroHash is the zero value hash (all zeros).  It is defined as a convenience.
var zeroHash chainhash.Hash

// newPeerMsg signifies a newly connected peer to the block handler.
type newPeerMsg struct {
	peer *ServerPeer
}

// invMsg packages a bitcoin inv message and the peer it came from together
// so the block handler has access to that information.
type invMsg struct {
	inv  *wire.MsgInv
	peer *ServerPeer
}

// headersMsg packages a bitcoin headers message and the peer it came from
// together so the block handler has access to that information.
type headersMsg struct {
	headers *wire.MsgHeaders
	peer    *ServerPeer
}

// donePeerMsg signifies a newly disconnected peer to the block handler.
type donePeerMsg struct {
	peer *ServerPeer
}

// txMsg packages a bitcoin tx message and the peer it came from together
// so the block handler has access to that information.
type txMsg struct {
	tx   *bchutil.Tx
	peer *ServerPeer
}

// notFoundMsg packages a bitcoin notfound message, with which a peer answers
// that it doesn't have what it was asked for, and the peer it came from.
type notFoundMsg struct {
	notFound *wire.MsgNotFound
	peer     *ServerPeer
}

// txRequest is an unconfirmed transaction that the block manager asked a peer
// for, with the other peers that announced it since, which it asks next if the
// peer doesn't send it.
type txRequest struct {
	peer       *ServerPeer
	announcers []*ServerPeer
}

// blockManager provides a concurrency safe block manager for handling all
// incoming blocks.
type blockManager struct {
	started  int32
	shutdown int32

	// blkHeaderProgressLogger is a progress logger that we'll use to
	// update the number of blocker headers we've processed in the past 10
	// seconds within the log.
	blkHeaderProgressLogger *headerProgressLogger

	// fltrHeaderProgessLogger is a process logger similar to the one
	// above, but we'll use it to update the progress of the set of filter
	// headers that we've verified in the past 10 seconds.
	fltrHeaderProgessLogger *headerProgressLogger

	// genesisHeader is the filter header of the genesis block.
	genesisHeader chainhash.Hash

	// headerTip will be set to the current block header tip at all times.
	// Callers MUST hold the lock below each time they read/write from
	// this field.
	headerTip uint32

	// headerTipHash will be set to the hash of the current block header
	// tip at all times.  Callers MUST hold the lock below each time they
	// read/write from this field.
	headerTipHash chainhash.Hash

	// newHeadersMtx is the mutex that should be held when reading/writing
	// the headerTip variable above.
	//
	// NOTE: When using this mutex along with newFilterHeadersMtx at the
	// same time, newHeadersMtx should always be acquired first.
	newHeadersMtx sync.RWMutex

	// newHeadersSignal is condition variable which will be used to notify
	// any waiting callers (via Broadcast()) that the tip of the current
	// chain has changed. This is useful when callers need to know we have
	// a new tip, but not necessarily each block that was connected during
	// switch over.
	newHeadersSignal *sync.Cond

	// filterRepairRequested is set when the filter headers we synced were
	// found to disagree with a block or with our peers, for cfHandler to
	// repair them, and filterRepairBackoffUntil is when we'll take a
	// request again after a repair that couldn't settle it. Callers MUST
	// hold newHeadersMtx, which cfHandler waits on, each time they
	// read/write from these fields.
	filterRepairRequested    bool
	filterRepairBackoffUntil time.Time

	// filterHeaderTip will be set to the height of the current filter
	// header tip at all times.  Callers MUST hold the lock below each time
	// they read/write from this field.
	filterHeaderTip uint32

	// filterHeaderTipHash will be set to the current block hash of the
	// block at height filterHeaderTip at all times.  Callers MUST hold the
	// lock below each time they read/write from this field.
	filterHeaderTipHash chainhash.Hash

	// newFilterHeadersMtx is the mutex that should be held when
	// reading/writing the filterHeaderTip variable above.
	//
	// NOTE: When using this mutex along with newHeadersMtx at the same
	// time, newHeadersMtx should always be acquired first.
	newFilterHeadersMtx sync.RWMutex

	// newFilterHeadersSignal is condition variable which will be used to
	// notify any waiting callers (via Broadcast()) that the tip of the
	// current filter header chain has changed. This is useful when callers
	// need to know we have a new tip, but not necessarily each filter
	// header that was connected during switch over.
	newFilterHeadersSignal *sync.Cond

	// syncPeer points to the peer that we're currently syncing block
	// headers from.
	syncPeer *ServerPeer

	// syncPeerMutex protects the above syncPeer pointer at all times.
	syncPeerMutex sync.RWMutex

	// server is a pointer to the main p2p server for Neutrino, we'll use
	// this pointer at times to do things like access the database, etc
	// TODO(halseth): replace with ChainSource interface to ease unit
	// testing.
	server *ChainService

	// queries is an interface allowing querying peers.
	queries QueryAccess

	// scriptTrees fetches the proofs and leaves of script filter entry
	// trees from peers.
	scriptTrees scriptTreeSource

	// scriptDisputeSilentMtx guards scriptDisputeSilent, which tracks
	// synced peers that stay silent across consecutive unsettled script
	// filter disputes.
	scriptDisputeSilentMtx sync.Mutex
	scriptDisputeSilent    map[string]scriptSilentPeer

	// scriptPeerSynced reports whether addr is connected and synced to
	// height, returning an identifier for that connection instance.
	scriptPeerSynced func(addr string, height uint32) (connected, synced bool, peerID any)

	// disconnectScriptPeer disconnects addr without banning it.
	disconnectScriptPeer func(addr string)

	// peerChan is a channel for messages that come from peers
	peerChan chan interface{}

	// firstPeerSignal is a channel that's sent upon once the main daemon
	// has made its first peer connection. We use this to ensure we don't
	// try to perform any queries before we have our first peer.
	firstPeerSignal <-chan struct{}

	// blockNtfnChan is a channel in which the latest block notifications
	// for the tip of the chain will be sent upon.
	blockNtfnChan chan blockntfns.BlockNtfn

	// filterRollbackMtx guards the fields below, which keep track of the
	// subscriptions to rollbacks of the filter headers.
	filterRollbackMtx sync.Mutex

	// filterRollbackSubs holds the channel of each subscription to
	// rollbacks of the filter headers, by the subscription's ID.
	filterRollbackSubs map[uint64]chan uint32

	// nextFilterRollbackSub is the ID of the next subscription to
	// rollbacks of the filter headers.
	nextFilterRollbackSub uint64

	// lowestFilterRollback is the lowest height the filter headers have
	// been rolled back to, if filterHeadersRolledBack says they have been.
	lowestFilterRollback    uint32
	filterHeadersRolledBack bool

	wg   sync.WaitGroup
	quit chan struct{}

	headerList     headerlist.Chain
	reorgList      headerlist.Chain
	startHeader    *headerlist.Node
	nextCheckpoint *chaincfg.Checkpoint
	lastRequested  chainhash.Hash

	// upgrade2027Tip is the last header after which the blocks are 1-minute
	// ones that upgrade2027Schedule was asked about, and upgrade2027Height
	// the height of the activation block of its branch.
	upgrade2027Tip    chainhash.Hash
	upgrade2027Height int32

	minRetargetTimespan int64 // target timespan / adjustment factor
	maxRetargetTimespan int64 // target timespan * adjustment factor
	blocksPerRetarget   int32 // target timespan / target time per block

	requestedTxns map[chainhash.Hash]*txRequest
}

// newBlockManager returns a new bitcoin block manager.  Use Start to begin
// processing asynchronous block and inv updates.
func newBlockManager(s *ChainService,
	firstPeerSignal <-chan struct{}) (*blockManager, error) {

	targetTimespan := int64(s.chainParams.TargetTimespan / time.Second)
	targetTimePerBlock := int64(s.chainParams.TargetTimePerBlock / time.Second)
	adjustmentFactor := s.chainParams.RetargetAdjustmentFactor

	bm := blockManager{
		server:        s,
		queries:       s,
		scriptTrees:   s,
		peerChan:      make(chan interface{}, MaxPeers*3),
		blockNtfnChan: make(chan blockntfns.BlockNtfn),
		blkHeaderProgressLogger: newBlockProgressLogger(
			"Processed", "block", log,
		),
		fltrHeaderProgessLogger: newBlockProgressLogger(
			"Verified", "filter header", log,
		),
		headerList: headerlist.NewBoundedMemoryChain(
			numMaxMemHeaders,
		),
		reorgList: headerlist.NewBoundedMemoryChain(
			numMaxMemHeaders,
		),
		quit:                make(chan struct{}),
		blocksPerRetarget:   int32(targetTimespan / targetTimePerBlock),
		minRetargetTimespan: targetTimespan / adjustmentFactor,
		maxRetargetTimespan: targetTimespan * adjustmentFactor,
		requestedTxns:       make(map[chainhash.Hash]*txRequest),
		firstPeerSignal:     firstPeerSignal,
		filterRollbackSubs:  make(map[uint64]chan uint32),
		scriptDisputeSilent: make(map[string]scriptSilentPeer),
		scriptPeerSynced: func(addr string, height uint32) (bool, bool, any) {
			sp := s.PeerByAddr(addr)
			if sp == nil || !sp.Connected() {
				return false, false, nil
			}
			return true, sp.LastBlock() >= int32(height), sp
		},
		disconnectScriptPeer: func(addr string) {
			if sp := s.PeerByAddr(addr); sp != nil {
				sp.Disconnect()
			}
		},
	}

	// Next we'll create the two signals that goroutines will use to wait
	// on a particular header chain height before starting their normal
	// duties.
	bm.newHeadersSignal = sync.NewCond(&bm.newHeadersMtx)
	bm.newFilterHeadersSignal = sync.NewCond(&bm.newFilterHeadersMtx)

	// We fetch the genesis header to use for verifying the first received
	// interval.
	genesisHeader, err := s.filterHeaders.FetchHeaderByHeight(0)
	if err != nil {
		return nil, err
	}
	bm.genesisHeader = *genesisHeader

	// Initialize the next checkpoint based on the current height.
	header, height, err := s.BlockHeaders.ChainTip()
	if err != nil {
		return nil, err
	}
	bm.nextCheckpoint = bm.findNextHeaderCheckpoint(int32(height))

	// We will initialize the header state with a cache of 1000 headers
	// more than enough to calculate the difficulty and guard against
	// a reorg.
	err = bm.headerList.ResetHeaderState(headerlist.Node{
		Header: *header,
		Height: int32(height),
	}, s.BlockHeaders)
	if err != nil {
		return nil, err
	}
	bm.headerTip = height
	bm.headerTipHash = header.BlockHash()

	// Finally, we'll set the filter header tip so any goroutines waiting
	// on the condition obtain the correct initial state.
	_, bm.filterHeaderTip, err = s.filterHeaders.ChainTip()
	if err != nil {
		return nil, err
	}

	// We must also ensure the the filter header tip hash is set to the
	// block hash at the filter tip height.
	fh, err := s.BlockHeaders.FetchHeaderByHeight(bm.filterHeaderTip)
	if err != nil {
		return nil, err
	}
	bm.filterHeaderTipHash = fh.BlockHash()

	return &bm, nil
}

// Start begins the core block handler which processes block and inv messages.
func (b *blockManager) Start() {
	// Already started?
	if atomic.AddInt32(&b.started, 1) != 1 {
		return
	}

	log.Trace("Starting block manager")
	b.wg.Add(2)
	go b.blockHandler()
	go func() {
		defer b.wg.Done()

		log.Debug("Waiting for peer connection...")

		// Before starting the cfHandler we want to make sure we are
		// connected with at least one peer.
		select {
		case <-b.firstPeerSignal:
		case <-b.quit:
			return
		}

		log.Debug("Peer connected, starting cfHandler.")
		b.cfHandler()
	}()
}

// Stop gracefully shuts down the block manager by stopping all asynchronous
// handlers and waiting for them to finish.
func (b *blockManager) Stop() error {
	if atomic.AddInt32(&b.shutdown, 1) != 1 {
		log.Warnf("Block manager is already in the process of " +
			"shutting down")
		return nil
	}

	// We'll send out update signals before the quit to ensure that any
	// goroutines waiting on them will properly exit.
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(time.Millisecond * 50)
		defer ticker.Stop()

		for {
			select {
			case <-done:
				return
			case <-ticker.C:
			}

			b.newHeadersSignal.Broadcast()
			b.newFilterHeadersSignal.Broadcast()
		}
	}()

	log.Infof("Block manager shutting down")
	close(b.quit)
	b.wg.Wait()

	close(done)
	return nil
}

// NewPeer informs the block manager of a newly active peer.
func (b *blockManager) NewPeer(sp *ServerPeer) {
	// Ignore if we are shutting down.
	if atomic.LoadInt32(&b.shutdown) != 0 {
		return
	}

	select {
	case b.peerChan <- &newPeerMsg{peer: sp}:
	case <-b.quit:
		return
	}
}

// handleNewPeerMsg deals with new peers that have signalled they may be
// considered as a sync peer (they have already successfully negotiated).  It
// also starts syncing if needed.  It is invoked from the syncHandler
// goroutine.
func (b *blockManager) handleNewPeerMsg(peers *list.List, sp *ServerPeer) {
	// Ignore if in the process of shutting down.
	if atomic.LoadInt32(&b.shutdown) != 0 {
		return
	}

	log.Infof("New valid peer %s (%s)", sp, sp.UserAgent())

	// Ignore the peer if it's not a sync candidate.
	if !b.isSyncCandidate(sp) {
		return
	}

	// Add the peer as a candidate to sync from.
	peers.PushBack(sp)

	// If we're current with our sync peer and the new peer is advertising
	// a higher block than the newest one we know of, request headers from
	// the new peer.
	_, height, err := b.server.BlockHeaders.ChainTip()
	if err != nil {
		log.Criticalf("Couldn't retrieve block header chain tip: %s",
			err)
		return
	}
	if height < uint32(sp.StartingHeight()) && b.BlockHeadersSynced() {
		locator, err := b.server.BlockHeaders.LatestBlockLocator()
		if err != nil {
			log.Criticalf("Couldn't retrieve latest block "+
				"locator: %s", err)
			return
		}
		stopHash := &zeroHash
		_ = sp.PushGetHeadersMsg(locator, stopHash)
	}

	// Start syncing by choosing the best candidate if needed.
	b.startSync(peers)
}

// DonePeer informs the blockmanager that a peer has disconnected.
func (b *blockManager) DonePeer(sp *ServerPeer) {
	// Ignore if we are shutting down.
	if atomic.LoadInt32(&b.shutdown) != 0 {
		return
	}

	select {
	case b.peerChan <- &donePeerMsg{peer: sp}:
	case <-b.quit:
		return
	}
}

// handleDonePeerMsg deals with peers that have signalled they are done.  It
// removes the peer as a candidate for syncing and in the case where it was the
// current sync peer, attempts to select a new best peer to sync from.  It is
// invoked from the syncHandler goroutine.
func (b *blockManager) handleDonePeerMsg(peers *list.List, sp *ServerPeer) {
	// Remove the peer from the list of candidate peers.
	for e := peers.Front(); e != nil; e = e.Next() {
		if e.Value == sp {
			peers.Remove(e)
			break
		}
	}

	log.Infof("Lost peer %s", sp)

	// Ask other peers for the transactions that sp was asked for, and no
	// longer count on it for the others.
	for hash, req := range b.requestedTxns {
		req.announcers = withoutPeer(req.announcers, sp)
		if req.peer == sp {
			b.askNextAnnouncer(hash, req)
		}
	}

	// Attempt to find a new peer to sync from if the quitting peer is the
	// sync peer.  Also, reset the header state.
	if b.SyncPeer() != nil && b.SyncPeer() == sp {
		b.syncPeerMutex.Lock()
		b.syncPeer = nil
		b.syncPeerMutex.Unlock()
		header, height, err := b.server.BlockHeaders.ChainTip()
		if err != nil {
			return
		}
		_ = b.headerList.ResetHeaderState(headerlist.Node{
			Header: *header,
			Height: int32(height),
		}, b.server.BlockHeaders)
		b.startSync(peers)
	}
}

// cfHandler is the cfheader download handler for the block manager. It must be
// run as a goroutine. It requests and processes cfheaders messages in a
// separate goroutine from the peer handlers.
func (b *blockManager) cfHandler() {
	defer log.Trace("Committed filter header handler done")

	var (
		// allCFCheckpoints is a map from our peers to the list of
		// filter checkpoints they respond to us with. We'll attempt to
		// get filter checkpoints immediately up to the latest block
		// checkpoint we've got stored to avoid doing unnecessary
		// fetches as the block headers are catching up.
		allCFCheckpoints map[string][]*chainhash.Hash

		// lastCp will point to the latest block checkpoint we have for
		// the active chain, if any.
		lastCp chaincfg.Checkpoint

		// blockCheckpoints is the list of block checkpoints for the
		// active chain.
		blockCheckpoints = b.server.chainParams.Checkpoints
	)

	// Set the variable to the latest block checkpoint if we have any for
	// this chain. Otherwise this block checkpoint will just stay at height
	// 0, which will prompt us to look at the block headers to fetch
	// checkpoints below.
	if len(blockCheckpoints) > 0 {
		lastCp = blockCheckpoints[len(blockCheckpoints)-1]
	}

waitForHeaders:
	// We'll wait until the main header sync is either finished or the
	// filter headers are lagging at least a checkpoint interval behind the
	// block headers, before we actually start to sync the set of
	// cfheaders. We do this to speed up the sync, as the check pointed
	// sync is faster, than fetching each header from each peer during the
	// normal "at tip" syncing.
	log.Infof("Waiting for more block headers, then will start "+
		"cfheaders sync from height %v...", b.filterHeaderTip)

	b.newHeadersSignal.L.Lock()
	b.newFilterHeadersMtx.RLock()
	for b.filterHeaderTip+wire.CFCheckptInterval > b.headerTip &&
		!b.BlockHeadersSynced() && !b.filterRepairRequested {

		b.newFilterHeadersMtx.RUnlock()
		b.newHeadersSignal.Wait()

		// While we're awake, we'll quickly check to see if we need to
		// quit early.
		select {
		case <-b.quit:
			b.newHeadersSignal.L.Unlock()
			return
		default:

		}

		// Re-acquire the lock in order to check for the filter header
		// tip at the next iteration of the loop.
		b.newFilterHeadersMtx.RLock()
	}
	b.newFilterHeadersMtx.RUnlock()
	b.newHeadersSignal.L.Unlock()

	// If we were asked to repair the filter headers, we'll do that first
	// and start over, as they may have been rolled back.
	if b.repairFilterHeadersIfRequested() {
		allCFCheckpoints = nil
		goto waitForHeaders
	}

	// Now that the block headers are finished or ahead of the filter
	// headers, we'll grab the current chain tip so we can base our filter
	// header sync off of that.
	lastHeader, lastHeight, err := b.server.BlockHeaders.ChainTip()
	if err != nil {
		log.Critical(err)
		return
	}
	lastHash := lastHeader.BlockHash()

	b.newFilterHeadersMtx.RLock()
	log.Infof("Starting cfheaders sync from (block_height=%v, "+
		"block_hash=%v) to (block_height=%v, block_hash=%v)",
		b.filterHeaderTip, b.filterHeaderTipHash, lastHeight,
		lastHeader.BlockHash())
	b.newFilterHeadersMtx.RUnlock()

	fType := b.server.filterType
	store := b.server.filterHeaders

	log.Infof("Starting cfheaders sync for filter_type=%v", fType)

	// If we have less than a full checkpoint's worth of blocks, such as on
	// simnet, we don't really need to request checkpoints as we'll get 0
	// from all peers. We can go on and just request the cfheaders.
	var goodCheckpoints []*chainhash.Hash
	for len(goodCheckpoints) == 0 && lastHeight >= wire.CFCheckptInterval {

		// Quit if requested.
		select {
		case <-b.quit:
			return
		default:
		}

		// If resolveConflict found that we disagree with our peers, it
		// asked for a repair of the filter headers, which we'll do
		// before we start over.
		if b.repairFilterHeadersIfRequested() {
			allCFCheckpoints = nil
			goto waitForHeaders
		}

		// If the height now exceeds the height at which we fetched the
		// checkpoints last time, we must query our peers again.
		if minCheckpointHeight(allCFCheckpoints) < lastHeight {
			// Start by getting the filter checkpoints up to the
			// height of our block header chain. If we have a chain
			// checkpoint that is past this height, we use that
			// instead. We do this so we don't have to fetch all
			// filter checkpoints each time our block header chain
			// advances.
			// TODO(halseth): fetch filter checkpoints up to the
			// best block of the connected peers.
			bestHeight := lastHeight
			bestHash := lastHash
			if bestHeight < uint32(lastCp.Height) {
				bestHeight = uint32(lastCp.Height)
				bestHash = *lastCp.Hash
			}

			log.Debugf("Getting filter checkpoints up to "+
				"height=%v, hash=%v", bestHeight, bestHash)
			allCFCheckpoints = b.getCheckpts(&bestHash, fType)
			if len(allCFCheckpoints) == 0 {
				log.Warnf("Unable to fetch set of " +
					"candidate checkpoints, trying again...")

				select {
				case <-time.After(retryTimeout):
				case <-b.quit:
					return
				}
				continue
			}
		}

		// Cap the received checkpoints at the current height, as we
		// can only verify checkpoints up to the height we have block
		// headers for.
		checkpoints := make(map[string][]*chainhash.Hash)
		for p, cps := range allCFCheckpoints {
			for i, cp := range cps {
				height := uint32(i+1) * wire.CFCheckptInterval
				if height > lastHeight {
					break
				}
				checkpoints[p] = append(checkpoints[p], cp)
			}
		}

		// See if we can detect which checkpoint list is correct. If
		// not, we will cycle again.
		goodCheckpoints, err = b.resolveConflict(
			checkpoints, store, fType,
		)
		if err != nil {
			log.Warnf("got error attempting to determine correct "+
				"cfheader checkpoints: %v, trying again", err)
		}
		if len(goodCheckpoints) == 0 {
			select {
			case <-time.After(retryTimeout):
			case <-b.quit:
				return
			}
		}
	}

	// Get all the headers up to the last known good checkpoint. If that
	// fails, we'll wait a bit and start over from the top.
	err = b.getCheckpointedCFHeaders(goodCheckpoints, store, fType)
	if err != nil {
		log.Errorf("Unable to fetch checkpointed cfheaders, "+
			"retrying: %v", err)

		select {
		case <-time.After(retryTimeout):
		case <-b.quit:
			return
		}
		goto waitForHeaders
	}

	// Now we check the headers again. If the block headers are not yet
	// current, then we go back to the loop waiting for them to finish.
	if !b.BlockHeadersSynced() {
		goto waitForHeaders
	}

	// If block headers are current, but the filter header tip is still
	// lagging more than a checkpoint interval behind the block header tip,
	// we also go back to the loop to utilize the faster check pointed
	// fetching.
	b.newHeadersMtx.RLock()
	b.newFilterHeadersMtx.RLock()
	if b.filterHeaderTip+wire.CFCheckptInterval <= b.headerTip {
		b.newFilterHeadersMtx.RUnlock()
		b.newHeadersMtx.RUnlock()
		goto waitForHeaders
	}
	b.newFilterHeadersMtx.RUnlock()
	b.newHeadersMtx.RUnlock()

	log.Infof("Fully caught up with cfheaders at height "+
		"%v, waiting at tip for new blocks", lastHeight)

	// Now that we've been fully caught up to the tip of the current header
	// chain, we'll wait here for a signal that more blocks have been
	// connected. If this happens then we'll do another round to fetch the
	// new set of filter new set of filter headers
	for {
		// We'll wait until the filter header tip and the header tip
		// are mismatched, or we're asked to repair the filter headers.
		b.newHeadersSignal.L.Lock()
		b.newFilterHeadersMtx.RLock()
		for b.filterHeaderTipHash == b.headerTipHash &&
			!b.filterRepairRequested {

			// We'll wait here until we're woken up by the
			// broadcast signal.
			b.newFilterHeadersMtx.RUnlock()
			b.newHeadersSignal.Wait()

			// Before we proceed, we'll check if we need to exit at
			// all.
			select {
			case <-b.quit:
				b.newHeadersSignal.L.Unlock()
				return
			default:
			}

			// Re-acquire the lock in order to check for the filter
			// header tip at the next iteration of the loop.
			b.newFilterHeadersMtx.RLock()
		}
		b.newFilterHeadersMtx.RUnlock()
		b.newHeadersSignal.L.Unlock()

		// If we were asked to repair the filter headers, we'll do that
		// first and start over, as they may have been rolled back far
		// enough to sync them from checkpoints again.
		if b.repairFilterHeadersIfRequested() {
			allCFCheckpoints = nil
			goto waitForHeaders
		}

		// At this point, we know that there're a set of new filter
		// headers to fetch, so we'll grab them now.
		if err = b.getUncheckpointedCFHeaders(
			store, fType,
		); err != nil {
			log.Debugf("couldn't get uncheckpointed headers for "+
				"%v: %v", fType, err)

			select {
			case <-time.After(retryTimeout):
			case <-b.quit:
				return
			}
		}

		// Quit if requested.
		select {
		case <-b.quit:
			return
		default:
		}
	}
}

// getUncheckpointedCFHeaders gets the next batch of cfheaders from the
// network, if it can, and resolves any conflicts between them. It then writes
// any verified headers to the store.
func (b *blockManager) getUncheckpointedCFHeaders(
	store *headerfs.FilterHeaderStore, fType wire.FilterType) error {

	// Get the filter header store's chain tip.
	filterTip, filtHeight, err := store.ChainTip()
	if err != nil {
		return fmt.Errorf("error getting filter chain tip: %v", err)
	}
	blockHeader, blockHeight, err := b.server.BlockHeaders.ChainTip()
	if err != nil {
		return fmt.Errorf("error getting block chain tip: %v", err)
	}

	// If the block height is somehow before the filter height, then this
	// means that we may still be handling a re-org, so we'll bail our so
	// we can retry after a timeout.
	if blockHeight < filtHeight {
		return fmt.Errorf("reorg in progress, waiting to get "+
			"uncheckpointed cfheaders (block height %d, filter "+
			"height %d", blockHeight, filtHeight)
	}

	// If the heights match, then we're fully synced, so we don't need to
	// do anything from there.
	if blockHeight == filtHeight {
		log.Tracef("cfheaders already caught up to blocks")
		return nil
	}

	log.Infof("Attempting to fetch set of un-checkpointed filters "+
		"at height=%v, hash=%v", blockHeight, blockHeader.BlockHash())

	// Query all peers for the responses.
	startHeight := filtHeight + 1
	headers, numHeaders := b.getCFHeadersForAllPeers(startHeight, fType)

	// A peer whose filter headers don't follow ours disagrees with us
	// about an earlier one, so either the peer or the filter headers we
	// synced are wrong. We'll leave its headers out and have a repair
	// settle which, rather than ban it, as it may be right.
	for peer, msg := range headers {
		if msg.PrevFilterHeader != *filterTip {
			log.Warnf("Filter headers from peer %v don't follow ours "+
				"at height %d", peer, filtHeight)
			b.requestFilterHeaderRepair()
			delete(headers, peer)
		}
	}

	if len(headers) == 0 {
		return fmt.Errorf("couldn't get cfheaders from peers")
	}

	// For each header, go through and check whether all headers messages
	// have the same filter hash. If we find a difference, get the block,
	// calculate the filter, and throw out any mismatching peers.
	for i := 0; i < numHeaders; i++ {
		if checkForCFHeaderMismatch(headers, i) {
			targetHeight := startHeight + uint32(i)

			badPeers, err := b.detectBadPeers(
				headers, targetHeight, uint32(i), fType,
			)
			if err != nil {
				return err
			}

			log.Warnf("Banning %v peers due to invalid filter "+
				"headers", len(badPeers))

			for _, peer := range badPeers {
				err := b.server.BanPeer(
					peer, banman.InvalidFilterHeader,
				)
				if err != nil {
					log.Errorf("Unable to ban peer %v: %v",
						peer, err)
				}
				sp := b.server.PeerByAddr(peer)
				if sp != nil {
					sp.Disconnect()
				}
				delete(headers, peer)
			}
		}
	}

	// Get the longest filter hash chain and write it to the store.
	key, maxLen := "", 0
	for peer, msg := range headers {
		if len(msg.FilterHashes) > maxLen {
			key, maxLen = peer, len(msg.FilterHashes)
		}
	}

	// We'll now fetch the set of pristine headers from the map. If ALL the
	// peers were banned, then we won't have a set of headers at all. We'll
	// return nil so we can go to the top of the loop and fetch from a new
	// set of peers.
	pristineHeaders, ok := headers[key]
	if !ok {
		return fmt.Errorf("all peers served bogus headers! retrying " +
			"with new set")
	}

	_, err = b.writeCFHeadersMsg(pristineHeaders, store)
	return err
}

// getCheckpointedCFHeaders catches a filter header store up with the
// checkpoints we got from the network. It assumes that the filter header store
// matches the checkpoints up to the tip of the store. An error reading or
// writing the stores is returned so the caller can retry.
func (b *blockManager) getCheckpointedCFHeaders(checkpoints []*chainhash.Hash,
	store *headerfs.FilterHeaderStore, fType wire.FilterType) error {

	// We keep going until we've caught up the filter header store with the
	// latest known checkpoint.
	curHeader, curHeight, err := store.ChainTip()
	if err != nil {
		return fmt.Errorf("failed getting chaintip from filter "+
			"store: %v", err)
	}

	initialFilterHeader := curHeader

	log.Infof("Fetching set of checkpointed cfheaders filters from "+
		"height=%v, hash=%v", curHeight, curHeader)

	// The starting interval is the checkpoint index that we'll be starting
	// from based on our current height in the filter header index.
	startingInterval := curHeight / wire.CFCheckptInterval

	log.Infof("Starting to query for cfheaders from "+
		"checkpoint_interval=%v", startingInterval)

	// We'll determine how many queries we'll make based on our starting
	// interval and our set of checkpoints. Each query will attempt to fetch
	// maxCFCheckptsPerQuery intervals worth of filter headers. If
	// maxCFCheckptsPerQuery is not a factor of the number of checkpoint
	// intervals to fetch, then an additional query will exist that spans
	// the remaining checkpoint intervals.
	numCheckpts := uint32(len(checkpoints)) - startingInterval
	numQueries := (numCheckpts + maxCFCheckptsPerQuery - 1) / maxCFCheckptsPerQuery
	queryMsgs := make([]wire.Message, 0, numQueries)

	// We'll also create an additional set of maps that we'll use to
	// re-order the responses as we get them in.
	queryResponses := make(map[uint32]*wire.MsgCFHeaders, numQueries)
	stopHashes := make(map[chainhash.Hash]uint32, numQueries)

	// Generate all of the requests we'll be batching and space to store
	// the responses. Also make a map of stophash to index to make it
	// easier to match against incoming responses.
	//
	// TODO(roasbeef): extract to func to test
	currentInterval := startingInterval
	for currentInterval < uint32(len(checkpoints)) {
		// Each checkpoint is spaced wire.CFCheckptInterval after the
		// prior one, so we'll fetch headers in batches using the
		// checkpoints as a guide. Our queries will consist of
		// maxCFCheckptsPerQuery unless we don't have enough checkpoints
		// to do so. In that case, our query will consist of whatever is
		// left.
		startHeightRange := currentInterval*wire.CFCheckptInterval + 1

		nextInterval := currentInterval + maxCFCheckptsPerQuery
		if nextInterval > uint32(len(checkpoints)) {
			nextInterval = uint32(len(checkpoints))
		}
		endHeightRange := nextInterval * wire.CFCheckptInterval

		log.Tracef("Checkpointed cfheaders request start_range=%v, "+
			"end_range=%v", startHeightRange, endHeightRange)

		// In order to fetch the range, we'll need the block header for
		// the end of the height range.
		stopHeader, err := b.server.BlockHeaders.FetchHeaderByHeight(
			endHeightRange,
		)
		if err != nil {
			return fmt.Errorf("failed getting block header at "+
				"height %v: %v", endHeightRange, err)
		}
		stopHash := stopHeader.BlockHash()

		// Once we have the stop hash, we can construct the query
		// message itself.
		queryMsg := wire.NewMsgGetCFHeaders(
			fType, startHeightRange, &stopHash,
		)

		// We'll mark that the ith interval is queried by this message,
		// and also map the stop hash back to the index of this message.
		queryMsgs = append(queryMsgs, queryMsg)
		stopHashes[stopHash] = currentInterval

		// With the query starting at the current interval constructed,
		// we'll move onto the next one.
		currentInterval = nextInterval
	}

	batchesCount := len(queryMsgs)
	if batchesCount == 0 {
		return nil
	}

	log.Infof("Attempting to query for %v cfheader batches", batchesCount)

	// If we can't write a response to the store, we'll stop the query and
	// return the error. The query also stops when the block manager quits.
	// writeErr is only set from the callback, which runs on this goroutine.
	var (
		writeErr  error
		queryQuit = make(chan struct{})
		quitOnce  sync.Once
		queryDone = make(chan struct{})
	)
	stopQuery := func() {
		quitOnce.Do(func() {
			close(queryQuit)
		})
	}
	defer close(queryDone)
	go func() {
		select {
		case <-b.quit:
			stopQuery()
		case <-queryDone:
		}
	}()

	// With the set of messages constructed, we'll now request the batch
	// all at once. This message will distributed the header requests
	// amongst all active peers, effectively sharding each query
	// dynamically.
	b.server.queryBatch(
		queryMsgs,

		// Callback to process potential replies. Always called from
		// the same goroutine as the outer function, so we don't have
		// to worry about synchronization.
		func(sp *ServerPeer, query wire.Message,
			resp wire.Message) bool {

			// Once a write has failed, we're only waiting for the
			// query to stop.
			if writeErr != nil {
				return false
			}

			r, ok := resp.(*wire.MsgCFHeaders)
			if !ok {
				// We are only looking for cfheaders messages.
				return false
			}

			q, ok := query.(*wire.MsgGetCFHeaders)
			if !ok {
				// We sent a getcfheaders message, so that's
				// what we should be comparing against.
				return false
			}

			// The response doesn't match the query.
			if q.FilterType != r.FilterType ||
				q.StopHash != r.StopHash {
				return false
			}

			checkPointIndex, ok := stopHashes[r.StopHash]
			if !ok {
				// We never requested a matching stop hash.
				return false
			}

			// Use either the genesis header or the previous
			// checkpoint index as the previous checkpoint when
			// verifying that the filter headers in the response
			// match up.
			prevCheckpoint := &b.genesisHeader
			if checkPointIndex > 0 {
				prevCheckpoint = checkpoints[checkPointIndex-1]
			}

			// The index of the next checkpoint will depend on
			// whether the query was able to allocate
			// maxCFCheckptsPerQuery.
			nextCheckPointIndex := checkPointIndex + maxCFCheckptsPerQuery - 1
			if nextCheckPointIndex >= uint32(len(checkpoints)) {
				nextCheckPointIndex = uint32(len(checkpoints)) - 1
			}
			nextCheckpoint := checkpoints[nextCheckPointIndex]

			// The response doesn't match the checkpoint.
			if !verifyCheckpoint(prevCheckpoint, nextCheckpoint, r) {
				log.Warnf("Checkpoints at index %v don't match "+
					"response!!!", checkPointIndex)

				// If the peer gives us a header that doesn't
				// match what we know to be the best
				// checkpoint, then we'll ban the peer so we
				// can re-allocate the query elsewhere.
				peerAddr := sp.Addr()
				err := b.server.BanPeer(
					peerAddr,
					banman.InvalidFilterHeaderCheckpoint,
				)
				if err != nil {
					log.Errorf("Unable to ban peer %v: %v",
						peerAddr, err)
				}

				sp.Disconnect()

				return false
			}

			// Find the first and last height for the blocks
			// represented by this message.
			startHeight := checkPointIndex*wire.CFCheckptInterval + 1
			lastHeight := (nextCheckPointIndex + 1) * wire.CFCheckptInterval

			// The response must carry exactly one filter hash for
			// each block in the requested range. Matching the
			// checkpoints doesn't ensure that, and the heights we
			// write and the offset into the initial range below
			// both depend on it.
			numHashes := uint32(len(r.FilterHashes))
			if numHashes != lastHeight-startHeight+1 {
				peerAddr := sp.Addr()
				log.Warnf("Received %d cfheaders for range "+
					"%v-%v from peer %v, expected %d",
					numHashes, startHeight, lastHeight,
					peerAddr, lastHeight-startHeight+1)

				err := b.server.BanPeer(
					peerAddr, banman.InvalidFilterHeader,
				)
				if err != nil {
					log.Errorf("Unable to ban peer %v: %v",
						peerAddr, err)
				}

				sp.Disconnect()

				return false
			}

			// At this point, the response matches the query, and
			// the relevant checkpoint we got earlier, so we should
			// always return true so that the peer looking for the
			// answer to this query can move on to the next query.
			// We still have to check that these headers are next
			// before we write them; otherwise, we cache them if
			// they're too far ahead, or discard them if we don't
			// need them.

			log.Debugf("Got cfheaders from height=%v to "+
				"height=%v, prev_hash=%v", startHeight,
				lastHeight, r.PrevFilterHeader)

			// If this is out of order but not yet written, we can
			// verify that the checkpoints match, and then store
			// them.
			if startHeight > curHeight+1 {
				log.Debugf("Got response for headers at "+
					"height=%v, only at height=%v, stashing",
					startHeight, curHeight)

				queryResponses[checkPointIndex] = r

				return true
			}

			// If this is out of order stuff that's already been
			// written, we can ignore it.
			if lastHeight <= curHeight {
				log.Debugf("Received out of order reply "+
					"end_height=%v, already written", lastHeight)
				return true
			}

			// If this is the very first range we've requested, we
			// may already have a portion of the headers written to
			// disk.
			//
			// TODO(roasbeef): can eventually special case handle
			// this at the top
			if bytes.Equal(curHeader[:], initialFilterHeader[:]) {
				// So we'll set the prev header to our best
				// known header, and seek within the header
				// range a bit so we don't write any duplicate
				// headers.
				r.PrevFilterHeader = *curHeader
				offset := curHeight + 1 - startHeight
				if offset > uint32(len(r.FilterHashes)) {
					writeErr = fmt.Errorf("initial cfheaders "+
						"offset %d exceeds response size %d",
						offset, len(r.FilterHashes))
					stopQuery()
					return false
				}
				r.FilterHashes = r.FilterHashes[offset:]

				log.Debugf("Using offset %d for initial "+
					"filter header range (new prev_hash=%v)",
					offset, r.PrevFilterHeader)
			}

			curHeader, err = b.writeCFHeadersMsg(r, store)
			if err != nil {
				writeErr = fmt.Errorf("couldn't write "+
					"cfheaders msg: %v", err)
				stopQuery()
				return false
			}

			// Then, we cycle through any cached messages, adding
			// them to the batch and deleting them from the cache.
			for {
				// Determine the next checkpoint index we should
				// process.
				checkPointIndex += maxCFCheckptsPerQuery
				if checkPointIndex == uint32(len(checkpoints)) {
					checkPointIndex = uint32(len(checkpoints)) - 1
				}

				// We'll also update the current height of the
				// last written set of cfheaders.
				curHeight = checkPointIndex * wire.CFCheckptInterval

				// If we don't yet have the next response, then
				// we'll break out so we can wait for the peers
				// to respond with this message.
				r, ok := queryResponses[checkPointIndex]
				if !ok {
					break
				}

				// We have another response to write, so delete
				// it from the cache and write it.
				delete(queryResponses, checkPointIndex)

				log.Debugf("Writing cfheaders at height=%v to "+
					"next checkpoint", curHeight)

				// As we write the set of headers to disk, we
				// also obtain the hash of the last filter
				// header we've written to disk so we can
				// properly set the PrevFilterHeader field of
				// the next message.
				curHeader, err = b.writeCFHeadersMsg(r, store)
				if err != nil {
					writeErr = fmt.Errorf("couldn't write "+
						"cfheaders msg: %v", err)
					stopQuery()
					return false
				}
			}

			return true
		},

		// Stops when the block manager quits or a write fails.
		queryQuit,
	)

	return writeErr
}

// writeCFHeadersMsg writes a cfheaders message to the specified store. It
// assumes that everything is being written in order. The hints are required to
// store the correct block heights for the filters. We also return final
// constructed cfheader in this range as this lets callers populate the prev
// filter header field in the next message range before writing to disk.
func (b *blockManager) writeCFHeadersMsg(msg *wire.MsgCFHeaders,
	store *headerfs.FilterHeaderStore) (*chainhash.Hash, error) {

	// A message without filter hashes has nothing to write, and the block
	// header lookup below needs at least one.
	if len(msg.FilterHashes) == 0 {
		return nil, fmt.Errorf("cfheaders message with stop hash %v "+
			"has no filter hashes", msg.StopHash)
	}

	// Check that the PrevFilterHeader is the same as the last stored so we
	// can prevent misalignment.
	tip, tipHeight, err := store.ChainTip()
	if err != nil {
		return nil, err
	}
	if *tip != msg.PrevFilterHeader {
		return nil, fmt.Errorf("attempt to write cfheaders out of "+
			"order! Tip=%v (height=%v), prev_hash=%v", *tip,
			tipHeight, msg.PrevFilterHeader)
	}

	// Cycle through the headers and compute each header based on the prev
	// header and the filter hash from the cfheaders response entries.
	lastHeader := msg.PrevFilterHeader
	headerBatch := make([]headerfs.FilterHeader, 0, len(msg.FilterHashes))
	for _, hash := range msg.FilterHashes {
		// header = dsha256(filterHash || prevHeader)
		lastHeader = chainhash.DoubleHashH(
			append(hash[:], lastHeader[:]...),
		)

		headerBatch = append(headerBatch, headerfs.FilterHeader{
			FilterHash: lastHeader,
		})
	}

	numHeaders := len(headerBatch)

	// We'll now query for the set of block headers which match each of
	// these filters headers in their corresponding chains. Our query will
	// return the headers for the entire checkpoint interval ending at the
	// designated stop hash.
	blockHeaders := b.server.BlockHeaders
	matchingBlockHeaders, startHeight, err := blockHeaders.FetchHeaderAncestors(
		uint32(numHeaders-1), &msg.StopHash,
	)
	if err != nil {
		return nil, err
	}

	// The filter headers must start right after the stored tip, or they
	// would be written at the wrong heights.
	if startHeight != tipHeight+1 ||
		len(matchingBlockHeaders) != numHeaders {

		return nil, fmt.Errorf("cfheaders for %d blocks ending at "+
			"stop hash %v don't follow the filter tip at height %v",
			numHeaders, msg.StopHash, tipHeight)
	}

	// The final height in our range will be offset to the end of this
	// particular checkpoint interval.
	lastHeight := startHeight + uint32(numHeaders) - 1
	lastBlockHeader := matchingBlockHeaders[numHeaders-1]
	lastHash := lastBlockHeader.BlockHash()

	// We only need to set the height and hash of the very last filter
	// header in the range to ensure that the index properly updates the
	// tip of the chain.
	headerBatch[numHeaders-1].HeaderHash = lastHash
	headerBatch[numHeaders-1].Height = lastHeight

	log.Debugf("Writing filter headers up to height=%v, hash=%v, "+
		"new_tip=%v", lastHeight, lastHash, lastHeader)

	// Write the header batch.
	err = store.WriteHeaders(headerBatch...)
	if err != nil {
		return nil, err
	}

	// Notify subscribers, and also update the filter header progress
	// logger at the same time.
	for i, header := range matchingBlockHeaders {
		header := header

		headerHeight := startHeight + uint32(i)
		b.fltrHeaderProgessLogger.LogBlockHeight(
			header.Timestamp, int32(headerHeight),
		)

		b.onBlockConnected(header, headerHeight)
	}

	// We'll also set the new header tip and notify any peers that the tip
	// has changed as well. Unlike the set of notifications above, this is
	// for sub-system that only need to know the height has changed rather
	// than know each new header that's been added to the tip.
	b.newFilterHeadersMtx.Lock()
	b.filterHeaderTip = lastHeight
	b.filterHeaderTipHash = lastHash
	b.newFilterHeadersMtx.Unlock()
	b.newFilterHeadersSignal.Broadcast()

	return &lastHeader, nil
}

// minCheckpointHeight returns the height of the last filter checkpoint for the
// shortest checkpoint list among the given lists.
func minCheckpointHeight(checkpoints map[string][]*chainhash.Hash) uint32 {
	// If the map is empty, return 0 immediately.
	if len(checkpoints) == 0 {
		return 0
	}

	// Otherwise return the length of the shortest one.
	minHeight := uint32(math.MaxUint32)
	for _, cps := range checkpoints {
		height := uint32(len(cps) * wire.CFCheckptInterval)
		if height < minHeight {
			minHeight = height
		}
	}
	return minHeight
}

// verifyHeaderCheckpoint verifies that a CFHeaders message matches the passed
// checkpoints. It assumes everything else has been checked, including filter
// type and stop hash matches, and returns true if matching and false if not.
func verifyCheckpoint(prevCheckpoint, nextCheckpoint *chainhash.Hash,
	cfheaders *wire.MsgCFHeaders) bool {

	if *prevCheckpoint != cfheaders.PrevFilterHeader {
		return false
	}

	lastHeader := cfheaders.PrevFilterHeader
	for _, hash := range cfheaders.FilterHashes {
		lastHeader = chainhash.DoubleHashH(
			append(hash[:], lastHeader[:]...),
		)
	}

	return lastHeader == *nextCheckpoint
}

// resolveConflict finds the correct checkpoint information, rewinds the header
// store if it's incorrect, and bans any peers giving us incorrect header
// information.
func (b *blockManager) resolveConflict(
	checkpoints map[string][]*chainhash.Hash,
	store *headerfs.FilterHeaderStore, fType wire.FilterType) (
	[]*chainhash.Hash, error) {

	// First check the served checkpoints against the hardcoded ones.
	for peer, cp := range checkpoints {
		for i, header := range cp {
			height := uint32((i + 1) * wire.CFCheckptInterval)
			err := chainsync.ControlCFHeader(
				b.server.chainParams, fType, height, header,
			)
			if err == chainsync.ErrCheckpointMismatch {
				log.Warnf("Banning peer=%v since served "+
					"checkpoints didn't match our "+
					"checkpoint at height %d", peer, height)

				err := b.server.BanPeer(
					peer, banman.InvalidFilterHeaderCheckpoint,
				)
				if err != nil {
					log.Errorf("Unable to ban peer %v: %v",
						peer, err)
				}
				delete(checkpoints, peer)
				break
			} else if err != nil {
				return nil, err
			}
		}
	}

	if len(checkpoints) == 0 {
		return nil, fmt.Errorf("no peer is serving good cfheader " +
			"checkpoints")
	}

	// Check if the remaining checkpoints are sane.
	heightDiff, err := checkCFCheckptSanity(checkpoints, store)
	if err != nil {
		return nil, err
	}

	// If we got -1, we have full agreement between all peers and the store.
	if heightDiff == -1 {
		// Take the first peer's checkpoint list and return it.
		for _, checkpts := range checkpoints {
			return checkpts, nil
		}
	}

	log.Warnf("Detected mismatch at index=%v for checkpoints!!!", heightDiff)

	// Delete any responses that have fewer checkpoints than where we see a
	// mismatch.
	for peer, checkpts := range checkpoints {
		if len(checkpts) < heightDiff {
			delete(checkpoints, peer)
		}
	}

	if len(checkpoints) == 0 {
		return nil, fmt.Errorf("no peer is serving good cfheaders")
	}

	// Now we get all of the mismatched CFHeaders from peers, and check
	// which ones are valid.
	// TODO(halseth): check if peer serves headers that matches its checkpoints
	startHeight := uint32(heightDiff) * wire.CFCheckptInterval
	headers, numHeaders := b.getCFHeadersForAllPeers(startHeight, fType)

	// Make sure we're working off the same baseline. Otherwise, we want to
	// go back and get checkpoints again.
	var hash chainhash.Hash
	for _, msg := range headers {
		if hash == zeroHash {
			hash = msg.PrevFilterHeader
		} else if hash != msg.PrevFilterHeader {
			return nil, fmt.Errorf("mismatch between filter " +
				"headers expected to be the same")
		}
	}

	// For each header, go through and check whether all headers messages
	// have the same filter hash. If we find a difference, get the block,
	// calculate the filter, and throw out any mismatching peers.
	for i := 0; i < numHeaders; i++ {
		if checkForCFHeaderMismatch(headers, i) {
			// Get the block header for this height, along with the
			// block as well.
			targetHeight := startHeight + uint32(i)

			badPeers, err := b.detectBadPeers(
				headers, targetHeight, uint32(i), fType,
			)
			if err != nil {
				return nil, err
			}

			log.Warnf("Banning %v peers due to invalid filter "+
				"headers", len(badPeers))

			for _, peer := range badPeers {
				err := b.server.BanPeer(
					peer, banman.InvalidFilterHeader,
				)
				if err != nil {
					log.Errorf("Unable to ban peer %v: %v",
						peer, err)
				}
				sp := b.server.PeerByAddr(peer)
				if sp != nil {
					sp.Disconnect()
				}
				delete(headers, peer)
				delete(checkpoints, peer)
			}
		}
	}

	// Any mismatches have now been thrown out. Delete any checkpoint
	// lists that don't have matching headers, as these are peers that
	// didn't respond, and ban them from future queries.
	for peer := range checkpoints {
		if _, ok := headers[peer]; !ok {
			err := b.server.BanPeer(
				peer, banman.InvalidFilterHeaderCheckpoint,
			)
			if err != nil {
				log.Errorf("Unable to ban peer %v: %v", peer,
					err)
			}
			sp := b.server.PeerByAddr(peer)
			if sp != nil {
				sp.Disconnect()
			}
			delete(checkpoints, peer)
		}
	}

	// Check sanity again. If we're sane, return a matching checkpoint
	// list. If not, return an error and download checkpoints from
	// remaining peers.
	heightDiff, err = checkCFCheckptSanity(checkpoints, store)
	if err != nil {
		return nil, err
	}

	// If we got -1, we have full agreement between all peers and the store.
	if heightDiff == -1 {
		// Take the first peer's checkpoint list and return it.
		for _, checkpts := range checkpoints {
			return checkpts, nil
		}
	}

	// Otherwise, return an error and allow the loop which calls this
	// function to call it again with the new set of peers. The
	// checkpoints may disagree with the filter headers we synced, which
	// trying again doesn't change, so we'll ask for a repair of the filter
	// headers to settle which are right.
	b.requestFilterHeaderRepair()
	return nil, fmt.Errorf("got mismatched checkpoints")
}

// checkForCFHeaderMismatch checks all peers' responses at a specific position
// and detects a mismatch. It returns true if a mismatch has occurred.
func checkForCFHeaderMismatch(headers map[string]*wire.MsgCFHeaders,
	idx int) bool {

	// First, see if we have a mismatch.
	hash := zeroHash
	for _, msg := range headers {
		if len(msg.FilterHashes) <= idx {
			continue
		}

		if hash == zeroHash {
			hash = *msg.FilterHashes[idx]
			continue
		}

		if hash != *msg.FilterHashes[idx] {
			// We've found a mismatch!
			return true
		}
	}

	return false
}

// detectBadPeers fetches filters and the block at the given height to attempt
// to detect which peers are serving bad filters.
func (b *blockManager) detectBadPeers(headers map[string]*wire.MsgCFHeaders,
	targetHeight, filterIndex uint32,
	fType wire.FilterType) ([]string, error) {

	log.Warnf("Detected cfheader mismatch at height=%v!!!", targetHeight)

	// Get the block header for this height.
	header, err := b.server.BlockHeaders.FetchHeaderByHeight(targetHeight)
	if err != nil {
		return nil, err
	}

	// A script filter can't be rebuilt from its block, so the peers'
	// proofs of what their filters hold settle it.
	if fType == wire.GCSFilterScripts {
		claims := make(map[string]chainhash.Hash, len(headers))
		for peer, msg := range headers {
			claims[peer] = *msg.FilterHashes[filterIndex]
		}
		return b.detectBadScriptPeers(header, targetHeight, claims)
	}

	// Fetch filters from the peers in question.
	// TODO(halseth): query only peers from headers map.
	filtersFromPeers := b.fetchFilterFromAllPeers(
		targetHeight, header.BlockHash(), fType,
	)

	var badPeers []string
	for peer, msg := range headers {
		filter, ok := filtersFromPeers[peer]

		// If a peer did not respond, ban it immediately.
		if !ok {
			log.Warnf("Peer %v did not respond to filter "+
				"request, considering bad", peer)
			badPeers = append(badPeers, peer)
			continue
		}

		// If the peer is serving filters that isn't consistent with
		// its filter hashes, ban it.
		hash, err := builder.GetFilterHash(filter)
		if err != nil {
			return nil, err
		}
		if hash != *msg.FilterHashes[filterIndex] {
			log.Warnf("Peer %v serving filters not consistent "+
				"with filter hashes, considering bad.", peer)
			badPeers = append(badPeers, peer)
		}
	}

	if len(badPeers) != 0 {
		return badPeers, nil
	}

	// If all peers responded with consistent filters and hashes, get the
	// block and use it to detect who is serving bad filters. We won't check
	// the block against the filter header we synced for it, as that may be
	// the one that's wrong.
	blockHash := header.BlockHash()
	block, err := b.server.fetchBlock(
		wire.NewInvVect(wire.InvTypeBlock, &blockHash), targetHeight,
		QueryQuit(b.quit),
	)
	if err != nil {
		return nil, err
	}

	log.Warnf("Attempting to reconcile cfheader mismatch amongst %v peers",
		len(headers))

	return resolveFilterMismatchFromBlock(
		block.MsgBlock(), fType, filtersFromPeers,

		// We'll require a strict majority of our peers to agree on
		// filters.
		(len(filtersFromPeers)+2)/2,
	)
}

// resolveFilterMismatchFromBlock will attempt to cross-reference each filter
// in filtersFromPeers with the given block, based on what we can reconstruct
// and verify from the filter in question. We'll return all the peers that
// returned what we believe to be an invalid filter. The threshold argument is
// the minimum number of peers we need to agree on a filter before banning the
// other peers.
func resolveFilterMismatchFromBlock(block *wire.MsgBlock,
	fType wire.FilterType, filtersFromPeers map[string]*gcs.Filter,
	_ int) ([]string, error) {

	badPeers := make(map[string]struct{})

	log.Infof("Attempting to pinpoint mismatch in cfheaders for block=%v",
		block.Header.BlockHash())

	switch fType {
	case wire.GCSFilterRegular:
		// With the regular filter we can reconstruct the full
		// filter from the block. If the peer didn't send us the
		// exact same filter, they are misbehaving.
		correctFilter, err := builder.BuildBasicFilter(block)
		if err != nil {
			return nil, err
		}
		correctBytes, err := correctFilter.NBytes()
		if err != nil {
			return nil, err
		}

		for peerAddr, filter := range filtersFromPeers {
			peerFilterBytes, err := filter.NBytes()
			if err != nil {
				badPeers[peerAddr] = struct{}{}
				continue
			}

			if !bytes.Equal(correctBytes, peerFilterBytes) {
				// If we're unable to query this
				// filter, then we'll immediately ban
				// this peer.
				log.Warnf("Unable to check filter "+
					"match for peer %v, marking "+
					"as bad: %v", peerAddr, err)

				badPeers[peerAddr] = struct{}{}
			}
		}
	default:
		return nil, fmt.Errorf("unknown filter: %v", fType)
	}

	// TODO: We can add an after-the-fact countermeasure here against
	// eclipse attacks. If the checkpoints don't match the store, we can
	// check whether the store or the checkpoints we got from the network
	// are correct.

	// With the set of bad peers known, we'll collect a slice of all the
	// faulty peers.
	invalidPeers := make([]string, 0, len(badPeers))
	for peer := range badPeers {
		invalidPeers = append(invalidPeers, peer)
	}

	return invalidPeers, nil
}

// requestFilterHeaderRepair asks cfHandler to repair the filter headers we
// synced, as they were found to disagree with a block or with our peers.
// Requests made while we back off after a repair that couldn't settle it are
// dropped, as the checks that make them are made again.
func (b *blockManager) requestFilterHeaderRepair() {
	b.newHeadersMtx.Lock()
	defer b.newHeadersMtx.Unlock()

	if time.Now().Before(b.filterRepairBackoffUntil) {
		log.Debugf("Not repairing the filter headers again before %v",
			b.filterRepairBackoffUntil)
		return
	}

	b.filterRepairRequested = true
	b.newHeadersSignal.Broadcast()
}

// repairFilterHeadersIfRequested repairs the filter headers if that was
// requested, and returns whether it was. If the repair can't settle whether
// the filter headers are right, we'll back off before taking another request.
func (b *blockManager) repairFilterHeadersIfRequested() bool {
	b.newHeadersMtx.Lock()
	requested := b.filterRepairRequested
	b.filterRepairRequested = false
	b.newHeadersMtx.Unlock()

	if !requested {
		return false
	}

	log.Infof("Checking our filter headers against our peers'")

	if err := b.repairFilterHeaders(); err != nil {
		log.Warnf("Unable to repair the filter headers, not trying "+
			"again for %v: %v", filterRepairBackoff, err)

		b.newHeadersMtx.Lock()
		b.filterRepairBackoffUntil = time.Now().Add(filterRepairBackoff)
		b.newHeadersMtx.Unlock()
	}

	return true
}

// repairFilterHeaders checks the filter headers we synced against our peers',
// as they were found to disagree with a block or with our peers, and repairs
// them. It finds the first block whose filter header differs between us and
// any peer, and builds the block's filter to settle who's right. If we are,
// the peers that differ are banned. If a peer is, the peers that differ from
// it are banned too, and our filter headers are rolled back to the block
// before, to be synced again. It returns an error if it can't settle it.
func (b *blockManager) repairFilterHeaders() error {
	fType := b.server.filterType
	store := b.server.filterHeaders

	_, storeTip, err := store.ChainTip()
	if err != nil {
		return err
	}

	// Each filter header commits to the ones before it, so once a peer's
	// differs from ours, every later one does too. We'll find the first
	// checkpoint where a peer's filter header differs from ours, if any,
	// so that we only fetch the filter headers that follow the one before.
	numCheckpoints := storeTip / wire.CFCheckptInterval
	differing := numCheckpoints
	if numCheckpoints > 0 {
		tipHeader, err := b.server.BlockHeaders.FetchHeaderByHeight(
			storeTip,
		)
		if err != nil {
			return err
		}
		tipHash := tipHeader.BlockHash()

		ours := make([]chainhash.Hash, numCheckpoints)
		for i := range ours {
			height := uint32(i+1) * wire.CFCheckptInterval
			header, err := store.FetchHeaderByHeight(height)
			if err != nil {
				return err
			}
			ours[i] = *header
		}

		for _, checkpoints := range b.getCheckpts(&tipHash, fType) {
			if uint32(len(checkpoints)) != numCheckpoints {
				continue
			}
			for i := uint32(0); i < differing; i++ {
				if *checkpoints[i] != ours[i] {
					differing = i
					break
				}
			}
		}
	}

	start := differing*wire.CFCheckptInterval + 1
	if start > storeTip {
		return fmt.Errorf("no peer's filter checkpoints differ from "+
			"ours up to height %d", storeTip)
	}

	// We'll fetch the filter headers that follow from every peer, which
	// all agree with ours before them, leaving out a peer that doesn't.
	prevHeader, err := store.FetchHeaderByHeight(start - 1)
	if err != nil {
		return err
	}
	headers, numHeaders := b.getCFHeadersForAllPeers(start, fType)
	peerHeaders := make(map[string][]chainhash.Hash, len(headers))
	for peer, msg := range headers {
		if msg.PrevFilterHeader != *prevHeader {
			continue
		}

		filterHeaders := make([]chainhash.Hash, len(msg.FilterHashes))
		filterHeader := msg.PrevFilterHeader
		for i, hash := range msg.FilterHashes {
			// header = dsha256(filterHash || prevHeader)
			filterHeader = chainhash.DoubleHashH(
				append(hash[:], filterHeader[:]...),
			)
			filterHeaders[i] = filterHeader
		}
		peerHeaders[peer] = filterHeaders
	}

	// Then we'll find the first block whose filter header differs between
	// us and any peer.
	var (
		height    uint32
		ourHeader *chainhash.Hash
	)
findDifference:
	for i := 0; i < numHeaders && start+uint32(i) <= storeTip; i++ {
		header, err := store.FetchHeaderByHeight(start + uint32(i))
		if err != nil {
			return err
		}

		for _, filterHeaders := range peerHeaders {
			if filterHeaders[i] != *header {
				height = start + uint32(i)
				ourHeader = header
				break findDifference
			}
		}
	}
	if ourHeader == nil {
		return fmt.Errorf("no peer's filter headers differ from ours "+
			"from height %d", start)
	}

	// The filter built from the block settles who's right, as every peer
	// agrees with our filter header for the block before.
	blockHeader, err := b.server.BlockHeaders.FetchHeaderByHeight(height)
	if err != nil {
		return err
	}
	blockHash := blockHeader.BlockHash()
	prevHeader, err = store.FetchHeaderByHeight(height - 1)
	if err != nil {
		return err
	}
	var want chainhash.Hash
	if fType == wire.GCSFilterScripts {
		// A script filter can't be built from its block.  The peers
		// that differ are told apart by their proofs instead, and the
		// filter header that is left is the one to keep.
		claims := make(map[string]chainhash.Hash, len(peerHeaders))
		for peer, filterHeaders := range peerHeaders {
			claims[peer] = filterHeaders[height-start]
		}
		want, err = b.scriptFilterHeaderOfPeers(
			blockHeader, height, *prevHeader, claims,
		)
	} else {
		want, err = b.regularFilterHeaderOfBlock(
			blockHash, height, *prevHeader,
		)
	}
	if err != nil {
		return err
	}

	// The filter headers we compared were for another chain if a reorg
	// replaced the block in the meantime.
	blockHeader, err = b.server.BlockHeaders.FetchHeaderByHeight(height)
	if err != nil || blockHeader.BlockHash() != blockHash {
		return fmt.Errorf("block %v at height %d was replaced while "+
			"checking its filter header", blockHash, height)
	}

	var (
		peerRight bool
		wrong     []string
	)
	for peer, filterHeaders := range peerHeaders {
		if filterHeaders[height-start] == want {
			peerRight = true
		} else {
			wrong = append(wrong, peer)
		}
	}
	if *ourHeader != want && !peerRight {
		return fmt.Errorf("neither our filter header nor any peer's "+
			"for block %v at height %d matches its filter",
			blockHash, height)
	}

	for _, peer := range wrong {
		log.Warnf("Banning peer %v, as its filter header for block %v "+
			"at height %d doesn't match the block's filter", peer,
			blockHash, height)

		err := b.server.BanPeer(peer, banman.InvalidFilterHeader)
		if err != nil {
			log.Errorf("Unable to ban peer %v: %v", peer, err)
		}
		if sp := b.server.PeerByAddr(peer); sp != nil {
			sp.Disconnect()
		}
	}

	if *ourHeader == want {
		return nil
	}

	log.Warnf("Our filter header for block %v at height %d doesn't match "+
		"the block's filter, rolling the filter headers back to height "+
		"%d", blockHash, height, height-1)

	return b.rollBackFilterHeaders(height - 1)
}

// regularFilterHeaderOfBlock fetches a block and returns the header of the
// regular filter built from it, after the previous block's filter header.
func (b *blockManager) regularFilterHeaderOfBlock(blockHash chainhash.Hash,
	height uint32, prevHeader chainhash.Hash) (chainhash.Hash, error) {

	block, err := b.server.fetchBlock(
		wire.NewInvVect(wire.InvTypeBlock, &blockHash), height,
		QueryQuit(b.quit),
	)
	if err != nil {
		return chainhash.Hash{}, err
	}
	filter, err := builder.BuildBasicFilter(block.MsgBlock())
	if err != nil {
		return chainhash.Hash{}, err
	}
	return builder.MakeHeaderForFilter(filter, prevHeader)
}

// getCFHeadersForAllPeers runs a query for cfheaders at a specific height and
// returns a map of responses from all peers. The second return value is the
// number for cfheaders in each response.
func (b *blockManager) getCFHeadersForAllPeers(height uint32,
	fType wire.FilterType) (map[string]*wire.MsgCFHeaders, int) {

	// Create the map we're returning.
	headers := make(map[string]*wire.MsgCFHeaders)

	// Get the header we expect at either the tip of the block header store
	// or at the end of the maximum-size response message, whichever is
	// larger.
	stopHeader, stopHeight, err := b.server.BlockHeaders.ChainTip()
	if err != nil {
		return nil, 0
	}
	if stopHeight-height >= wire.MaxCFHeadersPerMsg {
		stopHeader, err = b.server.BlockHeaders.FetchHeaderByHeight(
			height + wire.MaxCFHeadersPerMsg - 1,
		)
		if err != nil {
			return nil, 0
		}

		// We'll make sure we also update our stopHeight so we know how
		// many headers to expect below.
		stopHeight = height + wire.MaxCFHeadersPerMsg - 1
	}

	// Calculate the hash and use it to create the query message.
	stopHash := stopHeader.BlockHash()
	msg := wire.NewMsgGetCFHeaders(fType, height, &stopHash)
	numHeaders := int(stopHeight - height + 1)

	// Send the query to all peers and record their responses in the map.
	b.queries.queryAllPeers(
		msg,
		func(sp *ServerPeer, resp wire.Message, _ chan<- struct{},
			peerQuit chan<- struct{}) {
			switch m := resp.(type) {
			case *wire.MsgCFHeaders:
				if m.StopHash == stopHash &&
					m.FilterType == fType &&
					len(m.FilterHashes) == numHeaders {

					headers[sp.Addr()] = m

					// We got an answer from this peer so
					// that peer's goroutine can stop.
					close(peerQuit)
				}
			}
		},
	)

	return headers, numHeaders
}

// fetchFilterFromAllPeers attempts to fetch a filter for the target filter
// type and blocks from all peers connected to the block manager. This method
// returns a map which allows the caller to match a peer to the filter it
// responded with.
func (b *blockManager) fetchFilterFromAllPeers(
	height uint32, blockHash chainhash.Hash,
	filterType wire.FilterType) map[string]*gcs.Filter {

	served := b.fetchServedFilters(height, blockHash, filterType)
	filters := make(map[string]*gcs.Filter, len(served))
	for peer, f := range served {
		// Malformed filter data. We can ignore this message.
		if f.filter == nil {
			continue
		}
		filters[peer] = f.filter
	}
	return filters
}

// fetchServedFilters requests the filter of a block from every peer, like
// fetchFilterFromAllPeers, and returns each as it was served: a script filter
// with the root of the block's entry tree that came in front of it.
func (b *blockManager) fetchServedFilters(
	height uint32, blockHash chainhash.Hash,
	filterType wire.FilterType) map[string]servedFilter {

	// We'll use this map to collate all responses we receive from each
	// peer.
	filterResponses := make(map[string]servedFilter)

	// We'll now request the target filter from each peer, using a stop
	// hash at the target block hash to ensure we only get a single filter.
	fitlerReqMsg := wire.NewMsgGetCFilters(filterType, height, &blockHash)
	b.queries.queryAllPeers(
		fitlerReqMsg,
		func(sp *ServerPeer, resp wire.Message, _ chan<- struct{},
			_ chan<- struct{}) {

			switch response := resp.(type) {
			// We're only interested in "cfilter" messages.
			case *wire.MsgCFilter:
				// If the response doesn't match our request.
				// Ignore this message.
				if blockHash != response.BlockHash ||
					filterType != response.FilterType {
					return
				}

				// Now that we know we have the proper filter,
				// we'll decode it into an object the caller
				// can utilize.
				gcsFilter, root, err := parseServedFilter(
					filterType, response.Data,
				)
				if err != nil {
					// Malformed filter data, which no honest
					// peer sends: kept without a filter.
					filterResponses[sp.Addr()] = servedFilter{}
					return
				}

				// Now that we're able to properly parse this
				// filter, we'll assign it to its source peer,
				// and wait for the next response.
				filterResponses[sp.Addr()] = servedFilter{
					filter: gcsFilter,
					root:   root,
				}

			default:
			}
		},
	)

	return filterResponses
}

// getCheckpts runs a query for cfcheckpts against all peers and returns a map
// of responses.
func (b *blockManager) getCheckpts(lastHash *chainhash.Hash,
	fType wire.FilterType) map[string][]*chainhash.Hash {

	checkpoints := make(map[string][]*chainhash.Hash)
	getCheckptMsg := wire.NewMsgGetCFCheckpt(fType, lastHash)
	b.queries.queryAllPeers(
		getCheckptMsg,
		func(sp *ServerPeer, resp wire.Message, _ chan<- struct{},
			peerQuit chan<- struct{}) {
			switch m := resp.(type) {
			case *wire.MsgCFCheckpt:
				if m.FilterType == fType &&
					m.StopHash == *lastHash {
					checkpoints[sp.Addr()] = m.FilterHeaders
					close(peerQuit)
				}
			}
		},
	)
	return checkpoints
}

// checkCFCheckptSanity checks whether all peers which have responded agree.
// If so, it returns -1; otherwise, it returns the earliest index at which at
// least one of the peers differs. The checkpoints are also checked against the
// existing store up to the tip of the store. If all of the peers match but
// the store doesn't, the height at which the mismatch occurs is returned.
func checkCFCheckptSanity(cp map[string][]*chainhash.Hash,
	headerStore *headerfs.FilterHeaderStore) (int, error) {

	// Get the known best header to compare against checkpoints.
	_, storeTip, err := headerStore.ChainTip()
	if err != nil {
		return 0, err
	}

	// Determine the maximum length of each peer's checkpoint list. If they
	// differ, we don't return yet because we want to make sure they match
	// up to the shortest one.
	maxLen := 0
	for _, checkpoints := range cp {
		if len(checkpoints) > maxLen {
			maxLen = len(checkpoints)
		}
	}

	// Compare the actual checkpoints against each other and anything
	// stored in the header store.
	for i := 0; i < maxLen; i++ {
		var checkpoint chainhash.Hash
		for _, checkpoints := range cp {
			if i >= len(checkpoints) {
				continue
			}
			if checkpoint == zeroHash {
				checkpoint = *checkpoints[i]
			}
			if checkpoint != *checkpoints[i] {
				log.Warnf("mismatch at %v, expected %v got "+
					"%v", i, checkpoint, checkpoints[i])
				return i, nil
			}
		}

		ckptHeight := uint32((i + 1) * wire.CFCheckptInterval)

		if ckptHeight <= storeTip {
			header, err := headerStore.FetchHeaderByHeight(
				ckptHeight,
			)
			if err != nil {
				return i, err
			}

			if *header != checkpoint {
				log.Warnf("mismatch at height %v, expected %v got "+
					"%v", ckptHeight, header, checkpoint)
				return i, nil
			}
		}
	}

	return -1, nil
}

// blockHandler is the main handler for the block manager.  It must be run as a
// goroutine.  It processes block and inv messages in a separate goroutine from
// the peer handlers so the block (MsgBlock) messages are handled by a single
// thread without needing to lock memory data structures.  This is important
// because the block manager controls which blocks are needed and how
// the fetching should proceed.
func (b *blockManager) blockHandler() {
	defer b.wg.Done()

	candidatePeers := list.New()
out:
	for {
		// Now check peer messages and quit channels.
		select {
		case m := <-b.peerChan:
			switch msg := m.(type) {
			case *newPeerMsg:
				b.handleNewPeerMsg(candidatePeers, msg.peer)

			case *invMsg:
				b.handleInvMsg(msg)

			case *txMsg:
				b.handleTxMsg(msg)

			case *notFoundMsg:
				b.handleNotFoundMsg(msg)

			case *headersMsg:
				b.handleHeadersMsg(msg)

			case *donePeerMsg:
				b.handleDonePeerMsg(candidatePeers, msg.peer)

			default:
				log.Warnf("Invalid message type in block "+
					"handler: %T", msg)
			}

		case <-b.quit:
			break out
		}
	}

	log.Trace("Block handler done")
}

// SyncPeer returns the current sync peer.
func (b *blockManager) SyncPeer() *ServerPeer {
	b.syncPeerMutex.Lock()
	defer b.syncPeerMutex.Unlock()

	return b.syncPeer
}

// isSyncCandidate returns whether or not the peer is a candidate to consider
// syncing from.
func (b *blockManager) isSyncCandidate(sp *ServerPeer) bool {
	// The peer is not a candidate for sync if it's not a full node.
	return sp.Services()&wire.SFNodeNetwork == wire.SFNodeNetwork
}

// findNextHeaderCheckpoint returns the next checkpoint after the passed height.
// It returns nil when there is not one either because the height is already
// later than the final checkpoint or there are none for the current network.
func (b *blockManager) findNextHeaderCheckpoint(height int32) *chaincfg.Checkpoint {
	// There is no next checkpoint if there are none for this current
	// network.
	checkpoints := b.server.chainParams.Checkpoints
	if len(checkpoints) == 0 {
		return nil
	}

	// There is no next checkpoint if the height is already after the final
	// checkpoint.
	finalCheckpoint := &checkpoints[len(checkpoints)-1]
	if height >= finalCheckpoint.Height {
		return nil
	}

	// Find the next checkpoint.
	nextCheckpoint := finalCheckpoint
	for i := len(checkpoints) - 2; i >= 0; i-- {
		if height >= checkpoints[i].Height {
			break
		}
		nextCheckpoint = &checkpoints[i]
	}
	return nextCheckpoint
}

// findPreviousHeaderCheckpoint returns the last checkpoint before the passed
// height. It returns a checkpoint matching the genesis block when the height
// is earlier than the first checkpoint or there are no checkpoints for the
// current network. This is used for resetting state when a malicious peer
// sends us headers that don't lead up to a known checkpoint.
func (b *blockManager) findPreviousHeaderCheckpoint(height int32) *chaincfg.Checkpoint {
	// Start with the genesis block - earliest checkpoint to which our code
	// will want to reset
	prevCheckpoint := &chaincfg.Checkpoint{
		Height: 0,
		Hash:   b.server.chainParams.GenesisHash,
	}

	// Find the latest checkpoint lower than height or return genesis block
	// if there are none.
	checkpoints := b.server.chainParams.Checkpoints
	for i := 0; i < len(checkpoints); i++ {
		if height <= checkpoints[i].Height {
			break
		}
		prevCheckpoint = &checkpoints[i]
	}

	return prevCheckpoint
}

// startSync will choose the best peer among the available candidate peers to
// download/sync the blockchain from.  When syncing is already running, it
// simply returns.  It also examines the candidates for any which are no longer
// candidates and removes them as needed.
func (b *blockManager) startSync(peers *list.List) {
	// Return now if we're already syncing.
	if b.syncPeer != nil {
		return
	}

	_, bestHeight, err := b.server.BlockHeaders.ChainTip()
	if err != nil {
		log.Errorf("Failed to get hash and height for the "+
			"latest block: %s", err)
		return
	}

	var bestPeer *ServerPeer
	var enext *list.Element
	for e := peers.Front(); e != nil; e = enext {
		enext = e.Next()
		sp := e.Value.(*ServerPeer)

		// Remove sync candidate peers that are no longer candidates
		// due to passing their latest known block.
		//
		// NOTE: The < is intentional as opposed to <=.  While
		// techcnically the peer doesn't have a later block when it's
		// equal, it will likely have one soon so it is a reasonable
		// choice.  It also allows the case where both are at 0 such as
		// during regression test.
		if sp.LastBlock() < int32(bestHeight) {
			peers.Remove(e)
			continue
		}

		// TODO: Use a better algorithm to choose the best peer.
		// For now, just pick the candidate with the highest last block.
		if bestPeer == nil || sp.LastBlock() > bestPeer.LastBlock() {
			bestPeer = sp
		}
	}

	// Start syncing from the best peer if one was selected.
	if bestPeer != nil {
		locator, err := b.server.BlockHeaders.LatestBlockLocator()
		if err != nil {
			log.Errorf("Failed to get block locator for the "+
				"latest block: %s", err)
			return
		}

		log.Infof("Syncing to block height %d from peer %s",
			bestPeer.LastBlock(), bestPeer.Addr())

		// Now that we know we have a new sync peer, we'll lock it in
		// within the proper attribute.
		b.syncPeerMutex.Lock()
		b.syncPeer = bestPeer
		b.syncPeerMutex.Unlock()

		// By default will use the zero hash as our stop hash to query
		// for all the headers beyond our view of the network based on
		// our latest block locator.
		stopHash := &zeroHash

		// If we're still within the range of the set checkpoints, then
		// we'll use the next checkpoint to guide the set of headers we
		// fetch, setting our stop hash to the next checkpoint hash.
		if b.nextCheckpoint != nil && int32(bestHeight) < b.nextCheckpoint.Height {
			log.Infof("Downloading headers for blocks %d to "+
				"%d from peer %s", bestHeight+1,
				b.nextCheckpoint.Height, bestPeer.Addr())

			stopHash = b.nextCheckpoint.Hash
		} else {
			log.Infof("Fetching set of headers from tip "+
				"(height=%v) from peer %s", bestHeight,
				bestPeer.Addr())
		}

		// With our stop hash selected, we'll kick off the sync from
		// this peer with an initial GetHeaders message.
		_ = b.SyncPeer().PushGetHeadersMsg(locator, stopHash)
	} else {
		log.Warnf("No sync peer candidates available")
	}
}

// IsFullySynced returns whether or not the block manager believed it is fully
// synced to the connected peers, meaning both block headers and filter headers
// are current.
func (b *blockManager) IsFullySynced() bool {
	_, blockHeaderHeight, err := b.server.BlockHeaders.ChainTip()
	if err != nil {
		return false
	}

	_, filterHeaderHeight, err := b.server.filterHeaders.ChainTip()
	if err != nil {
		return false
	}

	// If the block headers and filter headers are not at the same height,
	// we cannot be fully synced.
	if blockHeaderHeight != filterHeaderHeight {
		return false
	}

	// Block and filter headers being at the same height, return whether
	// our block headers are synced.
	return b.BlockHeadersSynced()
}

// BlockHeadersSynced returns whether or not the block manager believes its
// block headers are synced with the connected peers.
func (b *blockManager) BlockHeadersSynced() bool {
	b.syncPeerMutex.RLock()
	defer b.syncPeerMutex.RUnlock()

	// Figure out the latest block we know.
	header, height, err := b.server.BlockHeaders.ChainTip()
	if err != nil {
		return false
	}

	// There is no last checkpoint if checkpoints are disabled or there are
	// none for this current network.
	checkpoints := b.server.chainParams.Checkpoints
	if len(checkpoints) != 0 {
		// We aren't current if the newest block we know of isn't ahead
		// of all checkpoints.
		if checkpoints[len(checkpoints)-1].Height >= int32(height) {
			return false
		}
	}

	// If we have a syncPeer and are below the block we are syncing to, we
	// are not current.
	if b.syncPeer != nil && int32(height) < b.syncPeer.LastBlock() {
		return false
	}

	// If our time source (median times of all the connected peers) is at
	// least 24 hours ahead of our best known block, we aren't current.
	minus24Hours := b.server.timeSource.AdjustedTime().Add(-24 * time.Hour)
	if header.Timestamp.Before(minus24Hours) {
		return false
	}

	// If we have no sync peer, we can assume we're current for now.
	if b.syncPeer == nil {
		return true
	}

	// If we have a syncPeer and the peer reported a higher known block
	// height on connect than we know the peer already has, we're probably
	// not current. If the peer is lying to us, other code will disconnect
	// it and then we'll re-check and notice that we're actually current.
	return b.syncPeer.LastBlock() >= b.syncPeer.StartingHeight()
}

// QueueInv adds the passed inv message and peer to the block handling queue.
func (b *blockManager) QueueInv(inv *wire.MsgInv, sp *ServerPeer) {
	// No channel handling here because peers do not need to block on inv
	// messages.
	if atomic.LoadInt32(&b.shutdown) != 0 {
		return
	}

	select {
	case b.peerChan <- &invMsg{inv: inv, peer: sp}:
	case <-b.quit:
		return
	}
}

// / QueueTx adds the passed transaction message and peer to the block handling
// queue. Responds to the done channel argument after the tx message is
// processed.
func (b *blockManager) QueueTx(tx *bchutil.Tx, sp *ServerPeer) {
	// No channel handling here because peers do not need to block on inv
	// messages.
	if atomic.LoadInt32(&b.shutdown) != 0 {
		return
	}

	select {
	case b.peerChan <- &txMsg{tx: tx, peer: sp}:
	case <-b.quit:
		return
	}
}

// handleInvMsg handles inv messages from all peers.
// We examine the inventory advertised by the remote peer and act accordingly.
func (b *blockManager) handleInvMsg(imsg *invMsg) {
	invVects := imsg.inv.InvList
	if b.BlockHeadersSynced() {
		wanted := make([]*wire.InvVect, 0, len(invVects))
		for _, iv := range invVects {
			if iv.Type == wire.InvTypeTx && b.wantTx(imsg.peer, iv.Hash) {
				wanted = append(wanted, iv)
			}
		}
		for _, gdmsg := range txGetData(wanted) {
			imsg.peer.QueueMessage(gdmsg, nil)
		}
	}

	// Attempt to find the final block in the inventory list.  There may
	// not be one.
	lastBlock := -1
	for i := len(invVects) - 1; i >= 0; i-- {
		if invVects[i].Type == wire.InvTypeBlock {
			lastBlock = i
			break
		}
	}

	// If this inv contains a block announcement, and this isn't coming from
	// our current sync peer or we're current, then update the last
	// announced block for this peer. We'll use this information later to
	// update the heights of peers based on blocks we've accepted that they
	// previously announced.
	if lastBlock != -1 && (imsg.peer != b.SyncPeer() || b.BlockHeadersSynced()) {
		imsg.peer.UpdateLastAnnouncedBlock(&invVects[lastBlock].Hash)
	}

	// Ignore invs from peers that aren't the sync if we are not current.
	// Helps prevent dealing with orphans.
	if imsg.peer != b.SyncPeer() && !b.BlockHeadersSynced() {
		return
	}

	// If our chain is current and a peer announces a block we already
	// know of, then update their current block height.
	if lastBlock != -1 && b.BlockHeadersSynced() {
		height, err := b.server.BlockHeaders.HeightFromHash(&invVects[lastBlock].Hash)
		if err == nil {
			imsg.peer.UpdateLastBlockHeight(int32(height))
		}
	}

	// Add blocks to the cache of known inventory for the peer.
	for _, iv := range invVects {
		if iv.Type == wire.InvTypeBlock {
			imsg.peer.AddKnownInventory(iv)
		}
	}

	// If this is the sync peer or we're current, get the headers for the
	// announced blocks and update the last announced block.
	if lastBlock != -1 && (imsg.peer == b.SyncPeer() || b.BlockHeadersSynced()) {
		lastEl := b.headerList.Back()
		var lastHash chainhash.Hash
		if lastEl != nil {
			lastHash = lastEl.Header.BlockHash()
		}

		// Only send getheaders if we don't already know about the last
		// block hash being announced.
		if lastHash != invVects[lastBlock].Hash && lastEl != nil &&
			b.lastRequested != invVects[lastBlock].Hash {

			// Make a locator starting from the latest known header
			// we've processed.
			locator := make(blockchain.BlockLocator, 0,
				wire.MaxBlockLocatorsPerMsg)
			locator = append(locator, &lastHash)

			// Add locator from the database as backup.
			knownLocator, err := b.server.BlockHeaders.LatestBlockLocator()
			if err == nil {
				locator = append(locator, knownLocator...)
			}

			// Get headers based on locator.
			err = imsg.peer.PushGetHeadersMsg(locator,
				&invVects[lastBlock].Hash)
			if err != nil {
				log.Warnf("Failed to send getheaders message "+
					"to peer %s: %s", imsg.peer.Addr(), err)
				return
			}
			b.lastRequested = invVects[lastBlock].Hash
		}
	}
}

// wantTx returns whether to ask sp for the transaction it announced: unless
// the mempool has it, or another peer was asked for it, which then remembers sp
// to ask instead if that peer doesn't send it.
func (b *blockManager) wantTx(sp *ServerPeer, hash chainhash.Hash) bool {
	if b.server.mempool.HaveTransaction(&hash) {
		return false
	}
	req, ok := b.requestedTxns[hash]
	if !ok {
		b.requestedTxns[hash] = &txRequest{peer: sp}
		return true
	}
	if req.peer != sp && !hasPeer(req.announcers, sp) {
		req.announcers = append(req.announcers, sp)
	}
	return false
}

// askNextAnnouncer asks the next peer that announced the transaction for it,
// as the peer asked won't send it, or forgets the request when no other peer
// announced it, so that a later announcement asks for it again.
func (b *blockManager) askNextAnnouncer(hash chainhash.Hash, req *txRequest) {
	if len(req.announcers) == 0 {
		delete(b.requestedTxns, hash)
		return
	}
	req.peer, req.announcers = req.announcers[0], req.announcers[1:]
	gdmsg := wire.NewMsgGetData()
	_ = gdmsg.AddInvVect(wire.NewInvVect(wire.InvTypeTx, &hash))
	req.peer.QueueMessage(gdmsg, nil)
}

// hasPeer returns whether peers has sp.
func hasPeer(peers []*ServerPeer, sp *ServerPeer) bool {
	for _, p := range peers {
		if p == sp {
			return true
		}
	}
	return false
}

// withoutPeer returns peers without sp.
func withoutPeer(peers []*ServerPeer, sp *ServerPeer) []*ServerPeer {
	var others []*ServerPeer
	for _, p := range peers {
		if p != sp {
			others = append(others, p)
		}
	}
	return others
}

// QueueNotFound adds the passed notfound message and peer to the block handling
// queue.
func (b *blockManager) QueueNotFound(notFound *wire.MsgNotFound, sp *ServerPeer) {
	if atomic.LoadInt32(&b.shutdown) != 0 {
		return
	}

	select {
	case b.peerChan <- &notFoundMsg{notFound: notFound, peer: sp}:
	case <-b.quit:
		return
	}
}

// handleNotFoundMsg asks other peers for the transactions that a peer answered
// it doesn't have, as one that was mined or dropped from its mempool.
func (b *blockManager) handleNotFoundMsg(nmsg *notFoundMsg) {
	for _, iv := range nmsg.notFound.InvList {
		if iv.Type != wire.InvTypeTx {
			continue
		}
		req, ok := b.requestedTxns[iv.Hash]
		if ok && req.peer == nmsg.peer {
			b.askNextAnnouncer(iv.Hash, req)
		}
	}
}

// handleTxMsg handles transaction messages from all peers.
func (b *blockManager) handleTxMsg(tmsg *txMsg) {
	txHash := tmsg.tx.Hash()
	if _, exists := b.requestedTxns[*txHash]; !exists {
		log.Warnf("Peer %s sent us a transaction we didn't request", tmsg.peer.Addr())
		return
	}
	b.server.mempool.AddTransaction(tmsg.tx)
	delete(b.requestedTxns, *txHash)
}

// maxGetDataTxs is the most transactions we ask a peer for in one getdata
// message.  bchd adds the number of items times 99 / 50,000, rounded down, to
// a peer's ban score for a getdata message, which is nothing for this many, and
// the reply to a mempool message can announce a whole mempool at once.
const maxGetDataTxs = 505

// txGetData returns the getdata messages that ask for the transactions of
// invVects, at most maxGetDataTxs to a message.
func txGetData(invVects []*wire.InvVect) []*wire.MsgGetData {
	var msgs []*wire.MsgGetData
	for len(invVects) > 0 {
		n := len(invVects)
		if n > maxGetDataTxs {
			n = maxGetDataTxs
		}
		gdmsg := wire.NewMsgGetDataSizeHint(uint(n))
		for _, iv := range invVects[:n] {
			_ = gdmsg.AddInvVect(iv)
		}
		msgs = append(msgs, gdmsg)
		invVects = invVects[n:]
	}
	return msgs
}

// QueueHeaders adds the passed headers message and peer to the block handling
// queue.
func (b *blockManager) QueueHeaders(headers *wire.MsgHeaders, sp *ServerPeer) {
	// No channel handling here because peers do not need to block on
	// headers messages.
	if atomic.LoadInt32(&b.shutdown) != 0 {
		return
	}

	select {
	case b.peerChan <- &headersMsg{headers: headers, peer: sp}:
	case <-b.quit:
		return
	}
}

// handleHeadersMsg handles headers messages from all peers.
func (b *blockManager) handleHeadersMsg(hmsg *headersMsg) {
	msg := hmsg.headers
	numHeaders := len(msg.Headers)

	// Nothing to do for an empty headers message.
	if numHeaders == 0 {
		return
	}

	// For checking to make sure blocks aren't too far in the future as of
	// the time we receive the headers message.
	now := b.server.timeSource.AdjustedTime()

	// We'll attempt to write the entire batch of validated headers
	// atomically in order to improve performance.
	headerWriteBatch := make([]headerfs.BlockHeader, 0, len(msg.Headers))

	// Check that each header in the message builds on the one before it.
	// The reorg path below counts the work of the remaining headers before
	// it links them, so headers that don't form a chain must be rejected
	// up front.
	if !areHeadersConnected(msg.Headers) {
		log.Warnf("Headers received from peer %s don't connect to "+
			"each other -- disconnecting", hmsg.peer.Addr())
		hmsg.peer.Disconnect()
		return
	}

	// Process all of the received headers ensuring each one connects to
	// the previous and that checkpoints match.
	receivedCheckpoint := false
	tooNew := false
	var finalHash *chainhash.Hash
headerLoop:
	for i, blockHeader := range msg.Headers {
		blockHash := blockHeader.BlockHash()
		finalHash = &blockHash

		// Ensure there is a previous header to compare against.
		prevNodeEl := b.headerList.Back()
		if prevNodeEl == nil {
			log.Warnf("Header list does not contain a previous" +
				"element as expected -- disconnecting peer")
			hmsg.peer.Disconnect()
			return
		}

		// Ensure the header properly connects to the previous one,
		// that the proof of work is good, and that the header's
		// timestamp isn't too far in the future, and add it to the
		// list of headers.
		node := headerlist.Node{Header: *blockHeader}
		prevNode := prevNodeEl
		prevHash := prevNode.Header.BlockHash()
		if prevHash.IsEqual(&blockHeader.PrevBlock) {
			err := b.checkHeaderSanity(blockHeader, now, false)
			if errors.Is(err, errHeaderTooNew) {
				// Keep the headers before this one, and leave
				// it and those after it for later.
				b.skipTooNewHeader(hmsg.peer, prevNode.Height+1, err)
				tooNew = true
				break headerLoop
			}
			if err != nil {
				log.Warnf("Header %d doesn't pass sanity check: "+
					"%s -- disconnecting peer", prevNode.Height+1, err)
				hmsg.peer.Disconnect()
				return
			}

			node.Height = prevNode.Height + 1
			node.SetPrev(prevNode)

			// This header checks out, so we'll add it to our write
			// batch.
			headerWriteBatch = append(headerWriteBatch, headerfs.BlockHeader{
				BlockHeader: blockHeader,
				Height:      uint32(node.Height),
			})

			hmsg.peer.UpdateLastBlockHeight(node.Height)

			b.blkHeaderProgressLogger.LogBlockHeight(
				blockHeader.Timestamp, node.Height,
			)

			// Finally initialize the header ->
			// map[filterHash]*peer map for filter header
			// validation purposes later.
			e := b.headerList.PushBack(node)
			if b.startHeader == nil {
				b.startHeader = e
			}
		} else {
			// The block doesn't connect to the last block we know.
			// We will need to do some additional checks to process
			// possible reorganizations or incorrect chain on
			// either our or the peer's side.
			//
			// If we got these headers from a peer that's not our
			// sync peer, they might not be aligned correctly or
			// even on the right chain. Just ignore the rest of the
			// message. However, if we're current, this might be a
			// reorg, in which case we'll either change our sync
			// peer or disconnect the peer that sent us these bad
			// headers.
			if hmsg.peer != b.SyncPeer() && !b.BlockHeadersSynced() {
				return
			}

			// Check if this is the last block we know of. This is
			// a shortcut for sendheaders so that each redundant
			// header doesn't cause a disk read.
			if blockHash == prevHash {
				continue
			}

			// Check if this block is known. If so, we continue to
			// the next one.
			_, _, err := b.server.BlockHeaders.FetchHeader(&blockHash)
			if err == nil {
				continue
			}

			// Check if the previous block is known. If it is, this
			// is probably a reorg based on the estimated latest
			// block that matches between us and the peer as
			// derived from the block locator we sent to request
			// these headers. Otherwise, the headers don't connect
			// to anything we know and we should disconnect the
			// peer.
			backHead, backHeight, err := b.server.BlockHeaders.FetchHeader(
				&blockHeader.PrevBlock,
			)
			if err != nil {
				log.Warnf("Received block header that does not"+
					" properly connect to the chain from"+
					" peer %s (%s) -- disconnecting",
					hmsg.peer.Addr(), err)
				hmsg.peer.Disconnect()
				return
			}

			// We've found a branch we weren't aware of. If the
			// branch is earlier than the latest synchronized
			// checkpoint, it's invalid and we need to disconnect
			// the reporting peer.
			prevCheckpoint := b.findPreviousHeaderCheckpoint(
				prevNode.Height,
			)
			if backHeight < uint32(prevCheckpoint.Height) {
				log.Errorf("Attempt at a reorg earlier than a "+
					"checkpoint past which we've already "+
					"synchronized -- disconnecting peer "+
					"%s", hmsg.peer.Addr())
				hmsg.peer.Disconnect()
				return
			}

			// Check the sanity of the new branch. If any of the
			// blocks don't pass sanity checks, disconnect the
			// peer.  We also keep track of the work represented by
			// these headers so we can compare it to the work in
			// the known good chain.
			_ = b.reorgList.ResetHeaderState(headerlist.Node{
				Header: *backHead,
				Height: int32(backHeight),
			}, b.server.BlockHeaders)
			totalWork := big.NewInt(0)
			for j, reorgHeader := range msg.Headers[i:] {
				err = b.checkHeaderSanity(reorgHeader, now, true)
				if errors.Is(err, errHeaderTooNew) {
					// The branch counts up to here for now.
					b.skipTooNewHeader(hmsg.peer,
						int32(backHeight+1)+int32(j), err)
					tooNew = true
					break
				}
				if err != nil {
					log.Warnf("Header %d doesn't pass sanity"+
						" check: %s -- disconnecting "+
						"peer", prevNode.Height+1, err)
					hmsg.peer.Disconnect()
					return
				}
				totalWork.Add(totalWork,
					blockchain.CalcWork(reorgHeader.Bits))
				b.reorgList.PushBack(headerlist.Node{
					Header: *reorgHeader,
					Height: int32(backHeight+1) + int32(j),
				})
			}
			log.Tracef("Sane reorg attempted. Total work from "+
				"reorg chain: %v", totalWork)

			// All the headers pass sanity checks. Now we calculate
			// the total work for the known chain.
			knownWork := big.NewInt(0)

			// This should NEVER be nil because the most recent
			// block is always pushed back by resetHeaderState
			knownEl := b.headerList.Back()
			var knownHead *wire.BlockHeader
			for j := uint32(prevNode.Height); j > backHeight; j-- {
				if knownEl != nil {
					knownHead = &knownEl.Header
					knownEl = knownEl.Prev()
				} else {
					knownHead, _, err = b.server.BlockHeaders.FetchHeader(
						&knownHead.PrevBlock)
					if err != nil {
						log.Criticalf("Can't get block"+
							"header for hash %s: "+
							"%v",
							knownHead.PrevBlock,
							err)
						// Should we panic here?
					}
				}
				knownWork.Add(knownWork,
					blockchain.CalcWork(knownHead.Bits))
			}

			log.Tracef("Total work from known chain: %v", knownWork)

			// Compare the two work totals and reject the new chain
			// if it doesn't have more work than the previously
			// known chain. Disconnect if it's actually less than
			// the known chain.
			switch knownWork.Cmp(totalWork) {
			case 1:
				// It may have more once we take the rest of it.
				if tooNew {
					return
				}
				log.Warnf("Reorg attempt that has less work "+
					"than known chain from peer %s -- "+
					"disconnecting", hmsg.peer.Addr())
				hmsg.peer.Disconnect()
				fallthrough
			case 0:
				return
			default:
			}

			// At this point, we have a valid reorg, so we roll
			// back the existing chain and add the new block
			// header.  We also change the sync peer. Then we can
			// continue with the rest of the headers in the message
			// as if nothing has happened.
			b.syncPeerMutex.Lock()
			b.syncPeer = hmsg.peer
			b.syncPeerMutex.Unlock()
			_, err = b.server.rollBackToHeight(backHeight)
			if err != nil {
				panic(fmt.Sprintf("Rollback failed: %s", err))
				// Should we panic here?
			}

			hdrs := headerfs.BlockHeader{
				BlockHeader: blockHeader,
				Height:      backHeight + 1,
			}
			err = b.server.BlockHeaders.WriteHeaders(hdrs)
			if err != nil {
				log.Criticalf("Couldn't write block to "+
					"database: %s", err)
				// Should we panic here?
			}

			_ = b.headerList.ResetHeaderState(headerlist.Node{
				Header: *backHead,
				Height: int32(backHeight),
			}, b.server.BlockHeaders)
			b.headerList.PushBack(headerlist.Node{
				Header: *blockHeader,
				Height: int32(backHeight + 1),
			})
		}

		// Verify the header at the next checkpoint height matches.
		if b.nextCheckpoint != nil && node.Height == b.nextCheckpoint.Height {
			nodeHash := node.Header.BlockHash()
			if nodeHash.IsEqual(b.nextCheckpoint.Hash) {
				receivedCheckpoint = true
				log.Infof("Verified downloaded block "+
					"header against checkpoint at height "+
					"%d/hash %s", node.Height, nodeHash)
			} else {
				log.Warnf("Block header at height %d/hash "+
					"%s from peer %s does NOT match "+
					"expected checkpoint hash of %s -- "+
					"disconnecting", node.Height,
					nodeHash, hmsg.peer.Addr(),
					b.nextCheckpoint.Hash)

				prevCheckpoint := b.findPreviousHeaderCheckpoint(
					node.Height,
				)

				log.Infof("Rolling back to previous validated "+
					"checkpoint at height %d/hash %s",
					prevCheckpoint.Height,
					prevCheckpoint.Hash)

				_, err := b.server.rollBackToHeight(uint32(
					prevCheckpoint.Height),
				)
				if err != nil {
					log.Criticalf("Rollback failed: %s",
						err)
					// Should we panic here?
				}

				hmsg.peer.Disconnect()
				return
			}
			break
		}
	}

	// The message may end with headers we already had, or with ones we left
	// for later, so the tip is the end of our list, not of the message.
	tip := b.headerList.Back()
	tipHash := tip.Header.BlockHash()

	// Nothing changed if the first header was already too new.
	if tooNew && tipHash == b.headerTipHash {
		return
	}

	log.Tracef("Writing header batch of %v block headers",
		len(headerWriteBatch))

	if len(headerWriteBatch) > 0 {
		// With all the headers in this batch validated, we'll write
		// them all in a single transaction such that this entire batch
		// is atomic.
		err := b.server.BlockHeaders.WriteHeaders(headerWriteBatch...)
		if err != nil {
			log.Errorf("Unable to write block headers: %v", err)
			return
		}
	}

	// When this header is a checkpoint, find the next checkpoint.
	if receivedCheckpoint {
		b.nextCheckpoint = b.findNextHeaderCheckpoint(tip.Height)
	}

	// If not current, request the next batch of headers starting from the
	// latest known header and ending with the next checkpoint.  A peer whose
	// next header is too new would only send it again, so we ask for it once
	// a block is announced.
	if !tooNew && (b.server.chainParams.Net == chaincfg.SimNetParams.Net ||
		!b.BlockHeadersSynced()) {

		locator := blockchain.BlockLocator([]*chainhash.Hash{finalHash})
		nextHash := zeroHash
		if b.nextCheckpoint != nil {
			nextHash = *b.nextCheckpoint.Hash
		}
		err := hmsg.peer.PushGetHeadersMsg(locator, &nextHash)
		if err != nil {
			log.Warnf("Failed to send getheaders message to "+
				"peer %s: %s", hmsg.peer.Addr(), err)
			return
		}
	}

	// Since we have a new set of headers written to disk, we'll send out a
	// new signal to notify any waiting sub-systems that they can now maybe
	// proceed do to us extending the header chain.
	b.newHeadersMtx.Lock()
	b.headerTip = uint32(tip.Height)
	b.headerTipHash = tipHash
	b.newHeadersMtx.Unlock()
	b.newHeadersSignal.Broadcast()

	// Clear the mempool to free up memory. This may mean we might receive
	// transactions we've previously downloaded but this is rather unlikely.
	b.server.mempool.Clear()
}

// skipTooNewHeader logs that a header the peer sent is left for later, as it's too
// far ahead of our clock, and has us ask for it again once the peer, or another
// one, announces a block, even if that repeats the last request.
func (b *blockManager) skipTooNewHeader(sp *ServerPeer, height int32, err error) {
	log.Warnf("Leaving header %d from peer %s for later, is the clock "+
		"right? %v", height, sp.Addr(), err)
	sp.AllowRepeatedRequests()
	b.lastRequested = chainhash.Hash{}
}

// areHeadersConnected returns true if each of the passed block headers builds
// on the one before it.
func areHeadersConnected(headers []*wire.BlockHeader) bool {
	for i := 1; i < len(headers); i++ {
		if headers[i].PrevBlock != headers[i-1].BlockHash() {
			return false
		}
	}

	return true
}

// checkHeaderSanity checks the PoW, and timestamp of a block header, when our clock
// reads now.
func (b *blockManager) checkHeaderSanity(blockHeader *wire.BlockHeader,
	now time.Time, reorgAttempt bool) error {

	diff, err := b.calcNextRequiredDifficulty(
		blockHeader.Timestamp, reorgAttempt)
	if err != nil {
		return err
	}
	if blockHeader.Bits != diff {
		return fmt.Errorf("block difficulty of %08x is not the required "+
			"%08x", blockHeader.Bits, diff)
	}
	stubBlock := bchutil.NewBlock(&wire.MsgBlock{
		Header: *blockHeader,
	})
	err = blockchain.CheckProofOfWork(stubBlock,
		blockchain.CompactToBig(diff))
	if err != nil {
		return err
	}
	// Ensure the block time is after the median time of the blocks before it,
	// so that the median time never goes back along a chain.
	hList := b.headerList
	if reorgAttempt {
		hList = b.reorgList
	}
	maxTimestamp := blockchain.CalcMaxBlockTime(now, time.Time{}, false)
	if lastNode := hList.Back(); lastNode != nil {
		medianTime := pastMedianTime(lastNode)
		if !blockHeader.Timestamp.After(medianTime) {
			return fmt.Errorf("block timestamp of %v is not after "+
				"the median time %v of the blocks before it",
				blockHeader.Timestamp, medianTime)
		}
		maxTimestamp = blockchain.CalcMaxBlockTime(
			now, medianTime, b.upgrade2027Active(medianTime))
	}
	// Ensure the block time is not too far in the future: 2 hours ahead of our
	// clock, or 12 minutes for the 1-minute blocks of the 2027 upgrade.  This
	// comes last, as a header with this error alone may be valid later.
	if blockHeader.Timestamp.After(maxTimestamp) {
		return fmt.Errorf("%w: %v", errHeaderTooNew, blockHeader.Timestamp)
	}
	return nil
}

// medianHeaders returns the headers whose median time is the median time past of
// the node: its own and the ones before it, up to headerfs.MedianTimeBlocks of
// them, or fewer when the list has no more.
func medianHeaders(node *headerlist.Node) []*wire.BlockHeader {
	headers := make([]*wire.BlockHeader, 0, headerfs.MedianTimeBlocks)
	for n := node; n != nil && len(headers) < headerfs.MedianTimeBlocks; n = n.Prev() {
		headers = append(headers, &n.Header)
	}
	return headers
}

// medianTime returns the median time of the headers.  As in the consensus rules,
// it is the later of the middle two for an even number of headers.
func medianTime(headers []*wire.BlockHeader) time.Time {
	times := make([]int64, 0, headerfs.MedianTimeBlocks)
	for _, header := range headers {
		times = append(times, header.Timestamp.Unix())
	}
	slices.Sort(times)
	return time.Unix(times[len(times)/2], 0)
}

// pastMedianTime returns the median time past of the node.
func pastMedianTime(node *headerlist.Node) time.Time {
	return medianTime(medianHeaders(node))
}

// selectDifficultyAdjustmentAlgorithm returns the difficulty adjustment algorithm that
// should be used when validating a block at the given height.
func (b *blockManager) selectDifficultyAdjustmentAlgorithm(height int32) blockchain.DifficultyAlgorithm {
	if height > b.server.chainParams.UahfForkHeight && height <= b.server.chainParams.DaaForkHeight {
		return blockchain.DifficultyEDA
	} else if height > b.server.chainParams.DaaForkHeight && height <= b.server.chainParams.AxionActivationHeight {
		return blockchain.DifficultyDAA
	} else if height > b.server.chainParams.AxionActivationHeight {
		return blockchain.DifficultyAsert
	}
	return blockchain.DifficultyLegacy
}

// getSuitableBlock locates the two parents of passed in block, sorts the three
// blocks by timestamp and returns the median.
func (b *blockManager) getSuitableBlock(node0 *headerlist.Node) (*headerlist.Node, error) {
	node1 := node0.Prev()
	if node1 == nil {
		return nil, errors.New("previous node is nil")
	}
	node2 := node1.Prev()
	if node2 == nil {
		return nil, errors.New("previous node is nil")
	}
	blocks := []*headerlist.Node{node2, node1, node0}
	if blocks[0].Header.Timestamp.Unix() > blocks[2].Header.Timestamp.Unix() {
		blocks[0], blocks[2] = blocks[2], blocks[0]
	}
	if blocks[0].Header.Timestamp.Unix() > blocks[1].Header.Timestamp.Unix() {
		blocks[0], blocks[1] = blocks[1], blocks[0]
	}
	if blocks[1].Header.Timestamp.Unix() > blocks[2].Header.Timestamp.Unix() {
		blocks[1], blocks[2] = blocks[2], blocks[1]
	}
	return blocks[1], nil
}

// calcNextRequiredDifficulty calculates the required difficulty for the block
// after the passed previous block node based on the difficulty retarget rules.
func (b *blockManager) calcNextRequiredDifficulty(newBlockTime time.Time,
	reorgAttempt bool) (uint32, error) {

	hList := b.headerList
	if reorgAttempt {
		hList = b.reorgList
	}

	lastNode := hList.Back()

	// Genesis block.
	if lastNode == nil {
		return b.server.chainParams.PowLimitBits, nil
	}

	// If regest or simnet we don't adjust the difficulty
	if b.server.chainParams.NoDifficultyAdjustment {
		return lastNode.Header.Bits, nil
	}

	algorithm := b.selectDifficultyAdjustmentAlgorithm(lastNode.Height + 1)

	switch algorithm {
	case blockchain.DifficultyLegacy, blockchain.DifficultyEDA:
		return b.calcLegacyRequiredDifficulty(lastNode, newBlockTime, hList, algorithm)
	case blockchain.DifficultyDAA:
		return b.calcDAARequiredDifficulty(lastNode, newBlockTime)
	case blockchain.DifficultyAsert:
		return b.calcAsertRequiredDifficulty(lastNode, newBlockTime)
	}
	return 0, errors.New("unknown difficulty algorithm")
}

// calcAsertRequiredDifficulty calculates the difficulty that ASERT requires of
// the block after lastNode.  It counts the time that the blocks since the anchor
// block should have taken in ticks, seconds, as blocks take 10 minutes up to the
// activation block of the 2027 upgrade and 1 minute after it.
func (b *blockManager) calcAsertRequiredDifficulty(lastNode *headerlist.Node,
	newBlockTime time.Time) (uint32, error) {

	params := &b.server.chainParams
	schedule, err := b.upgrade2027Schedule(lastNode)
	if err != nil {
		return 0, err
	}
	interval := schedule.NextBlockInterval(lastNode.Height)

	// Only a chain that activated 1-minute blocks before the anchor block
	// has fewer ticks than it, and no valid one did.
	ticks := schedule.HeightToTicks(lastNode.Height) -
		int64(params.AsertDifficultyAnchorHeight)*blockchain.LegacyBlockInterval
	if ticks < 0 {
		return 0, fmt.Errorf("block %d has fewer ticks than the anchor "+
			"block of the difficulty", lastNode.Height)
	}

	// For networks that support it, allow the minimum difficulty once more
	// than two target intervals have passed without a block.
	if params.ReduceMinDifficulty &&
		newBlockTime.Unix() > lastNode.Header.Timestamp.Unix()+2*interval {

		return params.PowLimitBits, nil
	}

	target := blockchain.CalcAsertTarget(
		blockchain.CompactToBig(params.AsertDifficultyAnchorBits),
		blockchain.LegacyBlockInterval, interval,
		lastNode.Header.Timestamp.Unix()-params.AsertDifficultyAnchorParentTimestamp,
		ticks, params.AsertDifficultyHalflife, params.PowLimit,
	)
	return blockchain.BigToCompact(target), nil
}

func (b *blockManager) calcDAARequiredDifficulty(lastNode *headerlist.Node, newBlockTime time.Time) (uint32, error) {
	// For networks that support it, allow special reduction of the
	// required difficulty once too much time has elapsed without
	// mining a block.
	if b.server.chainParams.ReduceMinDifficulty {
		// Return minimum difficulty when more than the desired
		// amount of time has elapsed without mining a block.
		reductionTime := int64(b.server.chainParams.MinDiffReductionTime /
			time.Second)
		allowMinTime := lastNode.Header.Timestamp.Unix() + reductionTime
		if newBlockTime.Unix() > allowMinTime {
			return b.server.chainParams.PowLimitBits, nil
		}
	}

	// Find the suitable blocks to use as the first and last nodes for the
	// purpose of the difficulty calculation. A suitable block is the median
	// timestamp out of the three prior.
	suitableLastNode, err := b.getSuitableBlock(lastNode)
	if err != nil {
		return 0, err
	}

	prev := lastNode
	for i := 0; i < difficultyAdjustmentWindow; i++ {
		prev = prev.Prev()
	}

	suitableFirstNode, err := b.getSuitableBlock(prev)
	if err != nil {
		return 0, err
	}

	// Add up the work done from the first to last suitable blocks.
	workSum := blockchain.CalcWork(suitableLastNode.Header.Bits)
	nextNode := suitableLastNode
	for {
		nextNode = nextNode.Prev()
		work := blockchain.CalcWork(nextNode.Header.Bits)
		workSum = workSum.Add(work, workSum)
		if nextNode.Height == suitableFirstNode.Height+1 {
			break
		}
	}

	// In order to avoid difficulty cliffs, we bound the amplitude of the
	// adjustement we are going to do.
	duration := suitableLastNode.Header.Timestamp.Unix() - suitableFirstNode.Header.Timestamp.Unix()
	if duration > 288*int64(b.server.chainParams.TargetTimePerBlock.Seconds()) {
		duration = 288 * int64(b.server.chainParams.TargetTimePerBlock.Seconds())
	} else if duration < 72*int64(b.server.chainParams.TargetTimePerBlock.Seconds()) {
		duration = 72 * int64(b.server.chainParams.TargetTimePerBlock.Seconds())
	}

	projectedWork := new(big.Int).Mul(workSum, big.NewInt(int64(b.server.chainParams.TargetTimePerBlock.Seconds())))

	pw := new(big.Int).Div(projectedWork, big.NewInt(duration))

	e := new(big.Int).Exp(big.NewInt(2), big.NewInt(256), nil)

	nt := new(big.Int).Sub(e, pw)

	newTarget := new(big.Int).Div(nt, pw)

	// clip again if above minimum target (too easy)
	if newTarget.Cmp(b.server.chainParams.PowLimit) > 0 {
		newTarget.Set(b.server.chainParams.PowLimit)
	}
	return blockchain.BigToCompact(newTarget), nil
}

func (b *blockManager) calcLegacyRequiredDifficulty(lastNode *headerlist.Node, newBlockTime time.Time, hList headerlist.Chain, algorithm blockchain.DifficultyAlgorithm) (uint32, error) {
	// Genesis block.
	if lastNode == nil {
		return b.server.chainParams.PowLimitBits, nil
	}

	// Return the previous block's difficulty requirements if this block
	// is not at a difficulty retarget interval.
	if (lastNode.Height+1)%b.blocksPerRetarget != 0 {
		// For networks that support it, allow special reduction of the
		// required difficulty once too much time has elapsed without
		// mining a block.
		if b.server.chainParams.ReduceMinDifficulty {
			// Return minimum difficulty when more than the desired
			// amount of time has elapsed without mining a block.
			reductionTime := int64(
				b.server.chainParams.MinDiffReductionTime /
					time.Second)
			allowMinTime := lastNode.Header.Timestamp.Unix() +
				reductionTime
			if newBlockTime.Unix() > allowMinTime {
				return b.server.chainParams.PowLimitBits, nil
			}

			// The block was mined within the desired timeframe, so
			// return the difficulty for the last block which did
			// not have the special minimum difficulty rule applied.
			prevBits, err := b.findPrevTestNetDifficulty(hList)
			if err != nil {
				return 0, err
			}
			return prevBits, nil
		}

		// If we're using the EDA check if we need to perform an emergency
		// difficulty adjustment
		if algorithm == blockchain.DifficultyEDA {
			// We can't go bellow the minimum, so early bail.
			oldTarget := blockchain.CompactToBig(lastNode.Header.Bits)
			if oldTarget.Cmp(b.server.chainParams.PowLimit) == 0 {
				return blockchain.BigToCompact(b.server.chainParams.PowLimit), nil
			}
			// If producing the last 6 block took less than 12h, we keep the same
			// difficulty.
			firstNode := lastNode
			for i := 0; i < 6; i++ {
				firstNode = firstNode.Prev()
			}

			medianTimeLast, err := b.server.BlockHeaders.CalcPastMedianTime(
				hList.FetchHeaderAncestors(lastNode, headerfs.MedianTimeBlocks))
			if err != nil {
				return 0, err
			}
			medianTimeFirst, err := b.server.BlockHeaders.CalcPastMedianTime(
				hList.FetchHeaderAncestors(firstNode, headerfs.MedianTimeBlocks))
			if err != nil {
				return 0, err
			}
			mtp6Blocks := medianTimeLast.Sub(medianTimeFirst)
			if mtp6Blocks >= 12*time.Hour {
				// If producing the last 6 block took more than 12h, increase the difficulty
				// target by 1/4 (which reduces the difficulty by 20%). This ensure the
				// chain do not get stuck in case we lose hashrate abruptly.
				nPow := blockchain.CompactToBig(lastNode.Header.Bits)
				shft := new(big.Int).Rsh(nPow, 2)
				nPow.Add(nPow, shft)

				// Make sure it doesn't go over limit
				if nPow.Cmp(b.server.chainParams.PowLimit) > 0 {
					return blockchain.BigToCompact(b.server.chainParams.PowLimit), nil
				}

				newTargetBits := blockchain.BigToCompact(nPow)
				log.Debugf("Emergency difficulty retarget at block height %d", lastNode.Height+1)
				log.Debugf("Old target %08x (%064x)", lastNode.Header.Bits, oldTarget)
				log.Debugf("New target %08x (%064x)", newTargetBits, blockchain.CompactToBig(newTargetBits))
				log.Debugf("Actual mtp time passed %s", mtp6Blocks)
				return newTargetBits, nil
			}
		}

		// For the main network (or any unrecognized networks), simply
		// return the previous block's difficulty requirements.
		return lastNode.Header.Bits, nil
	}

	// Get the block node at the previous retarget (targetTimespan days
	// worth of blocks).
	firstNode, err := b.server.BlockHeaders.FetchHeaderByHeight(
		uint32(lastNode.Height + 1 - b.blocksPerRetarget),
	)
	if err != nil {
		return 0, err
	}

	// Limit the amount of adjustment that can occur to the previous
	// difficulty.
	actualTimespan := lastNode.Header.Timestamp.Unix() -
		firstNode.Timestamp.Unix()
	adjustedTimespan := actualTimespan
	if actualTimespan < b.minRetargetTimespan {
		adjustedTimespan = b.minRetargetTimespan
	} else if actualTimespan > b.maxRetargetTimespan {
		adjustedTimespan = b.maxRetargetTimespan
	}

	// Calculate new target difficulty as:
	//  currentDifficulty * (adjustedTimespan / targetTimespan)
	// The result uses integer division which means it will be slightly
	// rounded down.  Bitcoind also uses integer division to calculate this
	// result.
	oldTarget := blockchain.CompactToBig(lastNode.Header.Bits)
	newTarget := new(big.Int).Mul(oldTarget, big.NewInt(adjustedTimespan))
	targetTimeSpan := int64(b.server.chainParams.TargetTimespan /
		time.Second)
	newTarget.Div(newTarget, big.NewInt(targetTimeSpan))

	// Limit new value to the proof of work limit.
	if newTarget.Cmp(b.server.chainParams.PowLimit) > 0 {
		newTarget.Set(b.server.chainParams.PowLimit)
	}

	// Log new target difficulty and return it.  The new target logging is
	// intentionally converting the bits back to a number instead of using
	// newTarget since conversion to the compact representation loses
	// precision.
	newTargetBits := blockchain.BigToCompact(newTarget)
	log.Debugf("Difficulty retarget at block height %d", lastNode.Height+1)
	log.Debugf("Old target %08x (%064x)", lastNode.Header.Bits, oldTarget)
	log.Debugf("New target %08x (%064x)", newTargetBits,
		blockchain.CompactToBig(newTargetBits))
	log.Debugf("Actual timespan %v, adjusted timespan %v, target timespan %v",
		time.Duration(actualTimespan)*time.Second,
		time.Duration(adjustedTimespan)*time.Second,
		b.server.chainParams.TargetTimespan)

	return newTargetBits, nil
}

// findPrevTestNetDifficulty returns the difficulty of the previous block which
// did not have the special testnet minimum difficulty rule applied.
func (b *blockManager) findPrevTestNetDifficulty(hList headerlist.Chain) (uint32, error) {
	startNode := hList.Back()

	// Genesis block.
	if startNode == nil {
		return b.server.chainParams.PowLimitBits, nil
	}

	// Search backwards through the chain for the last block without
	// the special rule applied.
	iterEl := startNode
	iterNode := &startNode.Header
	iterHeight := startNode.Height
	for iterNode != nil && iterHeight%b.blocksPerRetarget != 0 &&
		iterNode.Bits == b.server.chainParams.PowLimitBits {

		// Get the previous block node.  This function is used over
		// simply accessing iterNode.parent directly as it will
		// dynamically create previous block nodes as needed.  This
		// helps allow only the pieces of the chain that are needed
		// to remain in memory.
		iterHeight--
		el := iterEl.Prev()
		if el != nil {
			iterEl = el
			iterNode = &el.Header
		} else {
			node, err := b.server.BlockHeaders.FetchHeaderByHeight(
				uint32(iterHeight),
			)
			if err != nil {
				log.Errorf("GetBlockByHeight: %s", err)
				return 0, err
			}
			iterNode = node
		}
	}

	// Return the found difficulty or the minimum difficulty if no
	// appropriate block was found.
	lastBits := b.server.chainParams.PowLimitBits
	if iterNode != nil {
		lastBits = iterNode.Bits
	}
	return lastBits, nil
}

// onBlockConnected queues a block notification that extends the current chain.
func (b *blockManager) onBlockConnected(header wire.BlockHeader, height uint32) {
	select {
	case b.blockNtfnChan <- blockntfns.NewBlockConnected(header, height):
	case <-b.quit:
	}
}

// onBlockDisconnected queues a block notification that reorgs the current
// chain.
func (b *blockManager) onBlockDisconnected(headerDisconnected wire.BlockHeader,
	heightDisconnected uint32, newChainTip wire.BlockHeader) {

	select {
	case b.blockNtfnChan <- blockntfns.NewBlockDisconnected(
		headerDisconnected, heightDisconnected, newChainTip,
	):
	case <-b.quit:
	}
}

// Notifications exposes a receive-only channel in which the latest block
// notifications for the tip of the chain can be received.
func (b *blockManager) Notifications() <-chan blockntfns.BlockNtfn {
	return b.blockNtfnChan
}

// subscribeFilterHeaderRollbacks returns a channel that receives the height the
// filter headers were rolled back to each time they are, along with a function
// that cancels the subscription. The channel holds the lowest height that it
// hasn't delivered yet, and starts with the lowest height the filter headers
// were rolled back to before, if they were, as the subscriber may have scanned
// blocks above it with the wrong filters before it subscribed.
func (b *blockManager) subscribeFilterHeaderRollbacks() (<-chan uint32,
	func()) {

	b.filterRollbackMtx.Lock()
	defer b.filterRollbackMtx.Unlock()

	rollbacks := make(chan uint32, 1)
	if b.filterHeadersRolledBack {
		rollbacks <- b.lowestFilterRollback
	}

	id := b.nextFilterRollbackSub
	b.nextFilterRollbackSub++
	b.filterRollbackSubs[id] = rollbacks

	cancel := func() {
		b.filterRollbackMtx.Lock()
		delete(b.filterRollbackSubs, id)
		b.filterRollbackMtx.Unlock()
	}

	return rollbacks, cancel
}

// notifyFilterHeaderRollback notifies the subscribers to rollbacks of the
// filter headers that they were rolled back to the given height. A subscriber
// that hasn't received an earlier height yet is left with the lower of the two.
func (b *blockManager) notifyFilterHeaderRollback(height uint32) {
	b.filterRollbackMtx.Lock()
	defer b.filterRollbackMtx.Unlock()

	if !b.filterHeadersRolledBack || height < b.lowestFilterRollback {
		b.lowestFilterRollback = height
		b.filterHeadersRolledBack = true
	}

	// We hold the lock that every send on these channels is made under,
	// and their subscribers only receive, so once we've taken a height
	// that's waiting, there's room for the one we send.
	for _, rollbacks := range b.filterRollbackSubs {
		lowest := height
		select {
		case pending := <-rollbacks:
			lowest = min(lowest, pending)

		default:
		}

		rollbacks <- lowest
	}
}

// rollBackFilterHeaders rolls the filter headers back to the given height, as
// a repair does once it finds them wrong above it, and drops the filters we
// hold for the blocks above it, which were checked against them. Subscribers
// to rollbacks of the filter headers are notified, so that rescans scan those
// blocks again once their filter headers are synced again. The blocks aren't
// notified as disconnected, as they're still in the chain, but block
// subscribers are notified of them as connected again then.
func (b *blockManager) rollBackFilterHeaders(height uint32) error {
	store := b.server.filterHeaders
	dbFilterType := dbFilterTypeOf(b.server.filterType)

	// Filter queries hold this lock to keep and return the filters they
	// fetch, and we'll count the rollback under it, so that a query that
	// read the filter headers we drop keeps and returns none.
	b.server.filterGenMtx.Lock()
	defer b.server.filterGenMtx.Unlock()

	_, tipHeight, err := store.ChainTip()
	if err != nil {
		return err
	}
	if tipHeight <= height {
		return nil
	}
	b.server.filterGen++

	// We'll drop the filters first, so that should we fail to roll back
	// the filter headers, we'll fetch the filters again rather than keep
	// ones that were checked against filter headers that are wrong.
	batch := make([]*chainhash.Hash, 0, filterRollbackBatchSize)
	for h := height + 1; h <= tipHeight; h++ {
		header, err := b.server.BlockHeaders.FetchHeaderByHeight(h)
		if err != nil {
			return err
		}
		hash := header.BlockHash()

		_, err = b.server.FilterCache.Delete(cache.FilterCacheKey{
			BlockHash:  hash,
			FilterType: dbFilterType,
		})
		if err != nil {
			return err
		}

		batch = append(batch, &hash)
		if len(batch) == filterRollbackBatchSize || h == tipHeight {
			err := b.server.FilterDB.DeleteFilters(
				batch, dbFilterType,
			)
			if err != nil {
				return err
			}
			batch = batch[:0]
		}
	}

	newTip, err := b.server.BlockHeaders.FetchHeaderByHeight(height)
	if err != nil {
		return err
	}
	newTipHash := newTip.BlockHash()
	if _, err := store.RollbackToHeight(height, &newTipHash); err != nil {
		return err
	}
	b.setFilterHeaderTip(height, newTipHash)

	b.notifyFilterHeaderRollback(height)

	return nil
}

// setFilterHeaderTip sets the tip of the filter headers that we keep to the
// block at the given height with the given hash, once the filter headers were
// rolled back to it.
func (b *blockManager) setFilterHeaderTip(height uint32, hash chainhash.Hash) {
	b.newFilterHeadersMtx.Lock()
	b.filterHeaderTip = height
	b.filterHeaderTipHash = hash
	b.newFilterHeadersMtx.Unlock()
	b.newFilterHeadersSignal.Broadcast()
}

// NotificationsSinceHeight returns a backlog of block notifications starting
// from the given height to the tip of the chain. When providing a height of 0,
// a backlog will not be delivered.
func (b *blockManager) NotificationsSinceHeight(
	height uint32) ([]blockntfns.BlockNtfn, uint32, error) {

	b.newFilterHeadersMtx.RLock()
	bestHeight := b.filterHeaderTip
	b.newFilterHeadersMtx.RUnlock()

	// If a height of 0 is provided by the caller, then a backlog of
	// notifications is not needed.
	if height == 0 {
		return nil, bestHeight, nil
	}

	// If the best height matches the filter header tip, then we're done and
	// don't need to proceed any further.
	if bestHeight == height {
		return nil, bestHeight, nil
	}

	// If the request has a height later than a height we've yet to come
	// across in the chain, we'll return an error to indicate so to the
	// caller.
	if height > bestHeight {
		return nil, 0, fmt.Errorf("request with height %d is greater "+
			"than best height known %d: %w", height, bestHeight,
			blockntfns.ErrHeightNotReached)
	}

	// Otherwise, we need to read block headers from disk to deliver a
	// backlog to the caller before we proceed.
	blocks := make([]blockntfns.BlockNtfn, 0, bestHeight-height)
	for i := height + 1; i <= bestHeight; i++ {
		header, err := b.server.BlockHeaders.FetchHeaderByHeight(i)
		if err != nil {
			return nil, 0, err
		}

		blocks = append(blocks, blockntfns.NewBlockConnected(*header, i))
	}

	return blocks, bestHeight, nil
}
