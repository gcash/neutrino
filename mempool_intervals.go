package neutrino

import (
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/gcash/bchd/chaincfg/chainhash"
	"github.com/gcash/bchd/wire"
	"github.com/gcash/bchutil"
	"github.com/gcash/bchutil/gcs"
	"github.com/gcash/bchutil/gcs/builder"
)

// A node gathers the transactions it admits to its mempool into intervals of
// a few seconds and builds one script filter for each, keyed by the hash of
// those transactions.  A service that syncs script filters hears of
// unconfirmed transactions from one feed peer.  Only the feed is asked to
// send the filters, and a filter or a batch of transactions from any other
// peer is ignored.  When the feed disconnects, what it sent is dropped and
// another peer is asked, so two connections never share one record.
//
// An interval with fewer transactions than the floor is always downloaded,
// and its filter is not read.  A wallet on regular filters downloads every
// transaction a peer announces, so for these intervals the requests a peer
// sees are the same whatever the wallet watches.  An interval with that many
// transactions or more is downloaded only when its filter matches a watched
// script, which tells the peer that one of at least that many transactions
// is of interest and nothing more.  Asking only for the interval that
// matched, at the moment it matched, would tell the peer which interval it
// was however the request was padded, which is why a short interval is taken
// whole instead of being hidden inside a run.
//
// An interval to download is pending until the ban score has room for a
// getmptxs.  One request asks for the oldest pending sequence and every
// pending sequence that follows it with no gap.  Those become asked.
//
// A node answers requests in the order it got them, and the intervals of one
// in the order of their sequences, so an answer to a request shows that those
// sent before it are finished.  The oldest unfinished request is finished,
// too, once mpTxsWait has passed, plus the time its transactions take over a
// slow link, counted from the request or from the last transactions the feed
// sent, whichever is later, so a large run still arriving is not asked for
// twice.  What a finished request left unanswered is pending again.  The node
// always sends the first interval of a run and stops before it has sent more
// than 8MB, so a missing tail is reached by asking again, when it is first.
// An interval that mpTxsTries requests should have brought and didn't, or that
// the feed's newer intervals have pushed out of the hour a node keeps, is given
// up.  When its filter had matched, the feed has learned that and sent nothing
// for it, so it counts like a match that holds nothing we watch.
// Pending intervals are requested again on each later filter and once a
// second, so a match is fetched once the score has decayed even when no
// later interval arrives.
//
// An answer is accepted when it was asked for, it has the announced number
// of transactions, each full transaction has the ID it is listed with, and
// the double SHA-256 of their IDs is the announced interval hash.  It is
// then done, and a later answer is ignored.  The full transactions are
// delivered without the lock held.  An announcement of a sequence again with
// the same hash and count keeps the interval's state.  A different hash or
// count, or an answer that does not match, means the peer is misbehaving.
// So does, though less surely, an interval fetched because its filter
// matched whose transactions hold none of the keys that matched: a feed can
// make up such an interval to learn whether we watch a script.  That they hold
// another key of ours doesn't count, as a feed that knows one can add a
// transaction that holds it.  If it puts that key in the filter too, we ask for
// the interval whatever else the filter holds, so it learns nothing.  At most
// mpIntervalsKept intervals are remembered, which is as many as a node keeps;
// the oldest is dropped whatever its state.
//
// No service bit or protocol version tells which nodes send these filters.
// A feed has to prove it does by sending one, and until it has, peers keep
// announcing transactions as they do on regular filters.  A feed that sends
// none while transactions are announced to us is replaced by another peer,
// and is not taken again while one that wasn't tried is left.  A feed that
// proved it serves intervals and then sends no filter for mpFeedQuietWait has to
// prove it again, though it isn't replaced while it has time left to answer a
// request, as a large interval can hold up its filters on a slow link.  One that
// keeps serving is still replaced from time to time, so that no one peer sees
// for long which large intervals we download.

const (
	// DefaultMempoolFetchFloor is the floor used when none is configured.
	// An interval with fewer transactions than the floor is downloaded whole.
	DefaultMempoolFetchFloor = 200

	// mpIntervalsKept is an hour of intervals, which is what a node keeps.
	mpIntervalsKept = 720

	// mpTxsBanScore is what bchd adds to a peer's ban score for a getmptxs.
	mpTxsBanScore = 2

	// mpTxsWait is how long the feed has to answer a request, besides the
	// time the transactions take to arrive.
	mpTxsWait = 30 * time.Second

	// mpTxBytes and mpSlowLinkRate size how long a run takes to arrive: a
	// transaction of a few hundred bytes, over a link of 16 KiB a second,
	// as Tor and I2P can be.
	mpTxBytes      = 400
	mpSlowLinkRate = 16 * 1024

	// mpTxsWaitMaxTxs is the most transactions a request is waited for, as
	// the feed claims their number.  bchd closes an interval at 10,000
	// transactions, and answers a request with no more than 8MB.
	mpTxsWaitMaxTxs = 10000

	// mpTxsTries is how many requests an interval can be missing from the
	// answers of before it is given up.
	mpTxsTries = 3

	// mpNoMatchBanScore is added to the persistent ban score of a feed for
	// an interval fetched on a match whose transactions hold none of the
	// keys that matched, or that it never sent.  An honest feed sends one
	// now and then, as a filter matches by chance and a transaction can be
	// mined before we ask for it.  A feed that makes them up to probe what
	// we watch is banned after ten.
	mpNoMatchBanScore = 10

	// mpFeedProveWait is how long a feed that hasn't sent a filter yet
	// has, from the first transaction announced to us, before another
	// peer is taken: six of the node's intervals.
	mpFeedProveWait = 30 * time.Second

	// mpFeedQuietWait is how long a feed that has proved itself can send no
	// filter before it has to again: twelve of the node's intervals.  A
	// node sends no filter for an interval without transactions, so on a
	// quiet network peers announce the few there are.
	mpFeedQuietWait = time.Minute

	// mpMempoolAnswerWait is how long the transactions a peer announces
	// after we asked for its mempool are taken for the answer.  They can be
	// in the mempool since before the feed was asked for filters, so they
	// don't show that it would have sent one.
	mpMempoolAnswerWait = 30 * time.Second

	// mpFeedRotate is about how long a feed that sends filters is kept
	// before another peer is taken, give or take a third.
	mpFeedRotate = 15 * time.Minute

	// mpIntervalTick is how often pending intervals are asked for again when
	// no new filter arrives to ask on.
	mpIntervalTick = time.Second

	// noFeed is the peer id that means there is no feed.  A peer id is taken
	// from a counter that starts at zero and is increased by one when the
	// peer's version message arrives, so the first peer is 1 and no peer is
	// ever 0.
	noFeed = 0
)

// errMpTxs is returned when a peer announces a sequence again with a different
// hash or count, or sends transactions that are not the ones it announced.
var errMpTxs = errors.New("mptxs does not match the interval the peer announced")

// errMpTxsNoMatch is returned for an interval fetched because its filter
// matched keys we watch, whose transactions hold none of them.
var errMpTxsNoMatch = errors.New("mptxs of an interval whose filter matched " +
	"holds nothing that matched")

// intervalState is whether an announced interval is still to be downloaded,
// has been asked for, or will not be asked for.
type intervalState uint8

const (
	// intervalPending is waiting for a getmptxs.
	intervalPending intervalState = iota

	// intervalAsked was included in a getmptxs that isn't finished.
	intervalAsked

	// intervalDone was delivered, or was not downloaded because it is at
	// the floor and its filter did not match.  A later mptxs for it is
	// ignored.
	intervalDone
)

// mpInterval is one interval of mempool transactions the feed has announced.
type mpInterval struct {
	hash    chainhash.Hash
	txCount uint32
	state   intervalState

	// request is the one that asked for it, while it is asked, and tries is
	// how many finished requests should have brought it and didn't.
	request *mpRequest
	tries   int

	// matched holds the keys we watch that its filter matched, when it is
	// downloaded for them, until it is done.
	matched map[string]struct{}
}

// mpRequest is a getmptxs the feed hasn't finished answering.
type mpRequest struct {
	first, last uint32
	sent        time.Time
	wait        time.Duration

	// answered is whether an interval of it arrived, and top the highest
	// that did.
	answered bool
	top      uint32
}

// mempoolIntervals is the feed's intervals.  It decides which to download,
// asks for pending runs, and checks the transactions that come back.
type mempoolIntervals struct {
	mtx sync.Mutex

	floor   uint32
	entries func() [][]byte
	deliver func(tx *bchutil.Tx)
	now     func() time.Time

	// holds reports whether a transaction of an interval, which can be only
	// an ID, holds one of keys.  When it is nil, every transaction does.
	holds func(tx wire.MpTx, keys map[string]struct{}) bool

	// feedID is the feed peer, or noFeed.  intervals are the ones it has
	// announced that we still keep, and order is their sequence numbers as
	// they arrived, so the oldest can be dropped.  newest is the highest
	// sequence the feed announced, lastTxs when it last sent the
	// transactions of an interval we asked for, and requests those it
	// hasn't finished, in the order they were sent.
	feedID    int32
	intervals map[uint32]*mpInterval
	order     []uint32
	newest    uint32
	lastTxs   time.Time
	requests  []*mpRequest

	// unanswered counts the intervals given up that the feed was asked for
	// because their filter matched, until takeUnanswered.
	unanswered uint32

	// heard is when the feed last sent a new filter.
	heard time.Time

	// proven is whether the feed has sent a filter, which shows that it
	// serves them.  rotateAt is when a proven feed is replaced, and
	// announced when a transaction was first announced to us while the
	// feed hadn't proved itself, or zero.
	proven    bool
	rotateAt  time.Time
	announced time.Time

	// silent holds the peers that were feeds and sent no filter while
	// transactions were announced to us.
	silent map[int32]struct{}

	// mempoolAsked holds when each peer was last asked for its mempool.
	mempoolAsked map[int32]time.Time
}

// newMempoolIntervals returns an interval watcher.  floor is how many
// transactions an interval must hold before its filter is consulted; zero
// means DefaultMempoolFetchFloor.  entries returns the script keys to match
// a large interval's filter against, deliver takes each full transaction of
// an interval we asked for, and now is the clock asks are timed by.
func newMempoolIntervals(floor uint32, entries func() [][]byte,
	deliver func(tx *bchutil.Tx), now func() time.Time) *mempoolIntervals {

	if floor == 0 {
		floor = DefaultMempoolFetchFloor
	}
	return &mempoolIntervals{
		floor:     floor,
		entries:   entries,
		deliver:   deliver,
		now:       now,
		intervals: make(map[uint32]*mpInterval),
		silent:    make(map[int32]struct{}),

		mempoolAsked: make(map[int32]time.Time),
	}
}

// setFeed drops every interval recorded so far and takes id as the feed, which
// has yet to prove that it serves filters.  An id of 0 or less means there is
// no feed, because a connected peer's id is never 0.
func (m *mempoolIntervals) setFeed(id int32) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.takeFeed(id)
}

// takeFeed is setFeed with the lock held.
func (m *mempoolIntervals) takeFeed(id int32) {
	if id <= 0 {
		id = noFeed
	}
	m.feedID = id
	m.intervals = make(map[uint32]*mpInterval)
	m.order = nil
	m.newest = 0
	m.lastTxs = time.Time{}
	m.requests = nil
	m.heard = m.now()
	m.proven = false
	m.announced = time.Time{}

	// A third of mpFeedRotate either way, so that the time a feed is kept
	// can't be told in advance.
	third := int64(mpFeedRotate / 3)
	m.rotateAt = m.now().Add(mpFeedRotate - time.Duration(third) +
		time.Duration(rand.Int64N(2*third)))
}

// offer takes a new peer as the feed when there is none and the peer hasn't
// been a feed that sent no filters, and reports whether it did.
func (m *mempoolIntervals) offer(id int32) bool {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.feedID != noFeed || id <= 0 {
		return false
	}
	if _, ok := m.silent[id]; ok {
		return false
	}
	m.takeFeed(id)
	return true
}

// relayOff returns whether peers needn't announce transactions to us: the feed
// has shown that it sends the filters of intervals.
func (m *mempoolIntervals) relayOff() bool {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	return m.feedID != noFeed && m.proven
}

// checkQuiet has a feed that sent no filter for mpFeedQuietWait prove again that
// it serves them, so that peers announce transactions, and rotate replaces the
// feed if it stays silent while they do.
func (m *mempoolIntervals) checkQuiet() {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.feedID != noFeed && m.proven &&
		!m.now().Before(m.heard.Add(mpFeedQuietWait)) {

		m.proven = false
		m.announced = time.Time{}
	}
}

// takeUnanswered returns how many intervals were given up since the last call
// that the feed was asked for because their filter matched.  After a rotate
// that replaced the feed, they are those of the feed before.
func (m *mempoolIntervals) takeUnanswered() uint32 {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	n := m.unanswered
	m.unanswered = 0
	return n
}

// askedMempool notes that a peer is asked for its mempool, which it answers by
// announcing the transactions in it.
func (m *mempoolIntervals) askedMempool(peer int32) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	m.mempoolAsked[peer] = m.now()
}

// announcedTx notes that a peer announced a transaction to us, which shows that
// a feed that serves filters would have sent some, unless it can be the answer
// to our request for the peer's mempool.
func (m *mempoolIntervals) announcedTx(peer int32) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.feedID == noFeed || m.proven || !m.announced.IsZero() {
		return
	}
	now := m.now()
	if asked, ok := m.mempoolAsked[peer]; ok {
		if now.Before(asked.Add(mpMempoolAnswerWait)) {
			return
		}
		delete(m.mempoolAsked, peer)
	}
	m.announced = now
}

// rotateDue returns whether rotate would replace the feed now: one that sent
// no filter for mpFeedProveWait after a transaction was announced to us and has
// no time left to answer a request, a proven one that was kept its time, or none
// when there is none.
func (m *mempoolIntervals) rotateDue() bool {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	return m.rotateDueLocked()
}

// rotateDueLocked is rotateDue with the lock held.
func (m *mempoolIntervals) rotateDueLocked() bool {
	now := m.now()
	switch {
	case m.feedID == noFeed:
		return true
	case !m.proven:
		return !m.announced.IsZero() &&
			!now.Before(m.announced.Add(mpFeedProveWait)) &&
			(len(m.requests) == 0 || m.timeUp(now))
	default:
		return !now.Before(m.rotateAt)
	}
}

// rotate replaces the feed when rotateDue says so, with one of the connected
// peers given, and returns the new feed, or noFeed and false when it is kept.
// A feed that sent no filter is not taken again while a peer that hasn't been
// tried is left, and with none left there is no feed, so peers keep
// announcing transactions.  A proven feed is replaced only by another peer.
func (m *mempoolIntervals) rotate(connected []int32) (int32, bool) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if !m.rotateDueLocked() {
		return noFeed, false
	}
	old, proven := m.feedID, m.proven
	if old != noFeed && !proven {
		m.silent[old] = struct{}{}
	}
	candidates := m.candidates(old, connected)
	if len(candidates) > 0 || !proven {
		m.countUnanswered()
	}
	switch {
	case len(candidates) > 0:
		m.takeFeed(candidates[rand.IntN(len(candidates))])
		return m.feedID, true

	case old != noFeed && proven:
		// The only peer that serves stays the feed until its next
		// turn, with what it announced.
		third := int64(mpFeedRotate / 3)
		m.rotateAt = m.now().Add(mpFeedRotate - time.Duration(third) +
			time.Duration(rand.Int64N(2*third)))
		return noFeed, false

	case old == noFeed:
		return noFeed, false

	default:
		m.takeFeed(noFeed)
		return noFeed, true
	}
}

// countUnanswered counts the matches a feed that is replaced failed to answer
// for: those that a finished request should have brought, and those of a request
// older than its own wait.  A feed that answers the requests before it slowly
// puts off when it is finished, but not this.
func (m *mempoolIntervals) countUnanswered() {
	now := m.now()
	for _, iv := range m.intervals {
		if iv.state == intervalDone || len(iv.matched) == 0 {
			continue
		}
		req := iv.request
		if iv.tries > 0 || req != nil && !now.Before(req.sent.Add(req.wait)) {
			m.unanswered++
		}
	}
}

// candidates returns the connected peers that can become the feed in place of
// old: those that weren't silent feeds.
func (m *mempoolIntervals) candidates(old int32, connected []int32) []int32 {
	var candidates []int32
	for _, id := range connected {
		if _, ok := m.silent[id]; !ok && id != old && id > 0 {
			candidates = append(candidates, id)
		}
	}
	return candidates
}

// feedGone replaces a feed that disconnected with one of the connected peers
// given, other than the ones that were silent feeds, and returns the new
// feed, or noFeed, and whether gone was the feed.
func (m *mempoolIntervals) feedGone(gone int32, connected []int32) (int32, bool) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	delete(m.silent, gone)
	delete(m.mempoolAsked, gone)
	if m.feedID == noFeed || m.feedID != gone {
		return noFeed, false
	}
	next := int32(noFeed)
	if candidates := m.candidates(gone, connected); len(candidates) > 0 {
		next = candidates[rand.IntN(len(candidates))]
	}
	m.unanswered = 0
	m.takeFeed(next)
	return m.feedID, true
}

// feed returns the feed peer's id.
func (m *mempoolIntervals) feed() (int32, bool) {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.feedID == noFeed {
		return 0, false
	}
	return m.feedID, true
}

// onFilter records the interval msg announces from the feed and marks it
// pending when it is to be downloaded.  The same announcement again keeps
// the interval's state.  A different hash or count returns errMpTxs.  A peer
// that is not the feed, and a filter that is not a script filter, are ignored.
func (m *mempoolIntervals) onFilter(peer int32, msg *wire.MsgMpFilter) error {
	if msg.FilterType != wire.GCSFilterScripts {
		return nil
	}

	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.feedID == noFeed || peer != m.feedID {
		return nil
	}
	if iv := m.intervals[msg.Seq]; iv != nil {
		if iv.hash != msg.IntervalHash || iv.txCount != msg.TxCount {
			return errMpTxs
		}
		return nil
	}

	// A filter shows that the feed serves them.
	m.heard = m.now()
	m.proven = true
	m.announced = time.Time{}

	iv := &mpInterval{
		hash:    msg.IntervalHash,
		txCount: msg.TxCount,
		state:   intervalDone,
	}
	if msg.TxCount >= m.floor {
		iv.matched = m.matchedKeys(msg)
	}
	if msg.TxCount < m.floor || len(iv.matched) > 0 {
		iv.state = intervalPending
	}
	m.remember(msg.Seq, iv)
	if msg.Seq > m.newest {
		m.newest = msg.Seq
	}
	return nil
}

// matchedKeys returns the keys we watch that the filter of an interval at the
// floor or above matches.  Such an interval is downloaded only when there are
// any.  One below the floor always is, and its filter is not read, so the
// request does not depend on what we watch.  A filter that cannot be read
// matches nothing.
func (m *mempoolIntervals) matchedKeys(msg *wire.MsgMpFilter) map[string]struct{} {
	filter, err := gcs.FromNBytes(builder.DefaultP, builder.DefaultM, msg.Data)
	if err != nil || filter.N() == 0 {
		return nil
	}

	// entries only reads the requester, which calls nothing with its lock
	// held, so holding this lock across it cannot deadlock.
	matched := make(map[string]struct{})
	addMatches(matched, filter, builder.DeriveKey(&msg.IntervalHash), m.entries())
	return matched
}

// addMatches adds the entries that filter matches to matched.  A filter is read
// from its start for each question, so it is asked about all entries at once,
// and about each half of them while one matches.
func addMatches(matched map[string]struct{}, filter *gcs.Filter,
	key [gcs.KeySize]byte, entries [][]byte) {

	if len(entries) == 0 {
		return
	}
	if ok, err := filter.MatchAny(key, entries); err != nil || !ok {
		return
	}
	if len(entries) == 1 {
		matched[string(entries[0])] = struct{}{}
		return
	}
	half := len(entries) / 2
	addMatches(matched, filter, key, entries[:half])
	addMatches(matched, filter, key, entries[half:])
}

// remember stores iv and drops the oldest interval past mpIntervalsKept,
// whatever state it is in.  A node keeps no more than that either.
func (m *mempoolIntervals) remember(seq uint32, iv *mpInterval) {
	m.intervals[seq] = iv
	m.order = append(m.order, seq)
	for len(m.order) > mpIntervalsKept {
		if old := m.intervals[m.order[0]]; old != nil {
			m.giveUp(old)
		}
		delete(m.intervals, m.order[0])
		m.order = m.order[1:]
	}
}

// giveUp stops downloading an interval.  One the feed was asked for because its
// filter matched counts as unanswered: the feed has learned of the match.
func (m *mempoolIntervals) giveUp(iv *mpInterval) {
	if iv.state != intervalDone && len(iv.matched) > 0 &&
		(iv.state == intervalAsked || iv.tries > 0) {

		m.unanswered++
	}
	iv.state = intervalDone
	iv.request = nil
	iv.matched = nil
}

// finish ends the oldest request: the feed sends nothing more for it.  What it
// left unanswered is pending again, or given up.  An interval after the last
// one that arrived can be the tail the node cut off, which isn't held against
// it, as the next request starts there.
func (m *mempoolIntervals) finish() {
	req := m.requests[0]
	m.requests[0] = nil
	m.requests = m.requests[1:]
	for seq, iv := range m.intervals {
		if iv.request != req {
			continue
		}
		iv.request = nil
		if !req.answered || seq < req.top {
			iv.tries++
		}
		if iv.tries >= mpTxsTries {
			log.Debugf("Giving up mempool interval %d after %d "+
				"requests", seq, iv.tries)
			m.giveUp(iv)
			continue
		}
		iv.state = intervalPending
	}
}

// timeUp returns whether the feed has had its time to answer the oldest request.
func (m *mempoolIntervals) timeUp(now time.Time) bool {
	since := m.requests[0].sent
	if m.lastTxs.After(since) {
		since = m.lastTxs
	}
	return !now.Before(since.Add(m.requests[0].wait))
}

// expire finishes the requests whose time is up, oldest first, and gives up the
// intervals the feed no longer keeps.
func (m *mempoolIntervals) expire(now time.Time) {
	for len(m.requests) > 0 && m.timeUp(now) {
		m.finish()
	}
	for seq, iv := range m.intervals {
		// A node keeps an hour of intervals, and doesn't answer for
		// one it no longer keeps.
		if iv.state != intervalDone &&
			uint64(seq)+mpIntervalsKept <= uint64(m.newest) {

			log.Debugf("Giving up mempool interval %d, which the feed "+
				"no longer keeps", seq)
			m.giveUp(iv)
		}
	}
}

// next returns a getmptxs for the oldest run of pending intervals, after
// finishing the requests whose time is up.  take is called once, and only when
// there is a run; a false take leaves the run pending and returns nil.  There
// is no feed, or nothing is pending, when it returns nil without calling take.
func (m *mempoolIntervals) next(take func() bool) *wire.MsgGetMpTxs {
	m.mtx.Lock()
	defer m.mtx.Unlock()
	if m.feedID == noFeed {
		return nil
	}

	now := m.now()
	m.expire(now)
	first, ok := m.oldestPending()
	if !ok {
		return nil
	}
	last := m.runEnd(first)
	if !take() {
		return nil
	}
	req := &mpRequest{first: first, last: last, sent: now}
	var runTxs uint64
	for seq := first; ; seq++ {
		iv := m.intervals[seq]
		runTxs += uint64(iv.txCount)
		iv.state = intervalAsked
		iv.request = req
		if seq == last {
			break
		}
	}
	req.wait = mpTxsWaitFor(runTxs)
	m.requests = append(m.requests, req)
	return wire.NewMsgGetMpTxs(wire.GCSFilterScripts, first, last)
}

// mpTxsWaitFor returns how long the feed has to answer a request for intervals
// with txs transactions in all: mpTxsWait, and the time they take over a slow
// link, up to mpTxsWaitMaxTxs of them.
func mpTxsWaitFor(txs uint64) time.Duration {
	txs = min(txs, mpTxsWaitMaxTxs)
	return mpTxsWait + time.Duration(txs*mpTxBytes*uint64(time.Second)/mpSlowLinkRate)
}

// oldestPending returns the smallest sequence number that is pending.
func (m *mempoolIntervals) oldestPending() (uint32, bool) {
	var first uint32
	found := false
	for seq, iv := range m.intervals {
		if iv.state != intervalPending {
			continue
		}
		if !found || seq < first {
			first = seq
			found = true
		}
	}
	return first, found
}

// runEnd returns the last sequence of the pending run that starts at first.
// The run stops at a gap or at an interval that is not pending, and it does
// not step past the largest sequence number.
func (m *mempoolIntervals) runEnd(first uint32) uint32 {
	last := first
	for last < ^uint32(0) {
		next := m.intervals[last+1]
		if next == nil || next.state != intervalPending {
			break
		}
		last++
	}
	return last
}

// onTxs checks the transactions peer sent for one interval against the
// interval the feed announced.  An interval that is not asked is ignored,
// including one that is already done.  A count or interval hash that differs,
// or a full transaction with another ID than it is listed with, returns
// errMpTxs and leaves the interval asked, so a later correct answer can still
// be delivered.  The full transactions of an accepted answer are handed to
// deliver without the lock held, and an entry that is only an ID is skipped.
// It returns errMpTxsNoMatch, after delivering them, when the interval was
// fetched because its filter matched and none of its transactions holds a key
// that did.
func (m *mempoolIntervals) onTxs(peer int32, msg *wire.MsgMpTxs) error {
	m.mtx.Lock()

	var iv *mpInterval
	if m.feedID != noFeed && peer == m.feedID {
		iv = m.intervals[msg.Seq]
	}
	if iv == nil || iv.state != intervalAsked {
		m.mtx.Unlock()
		return nil
	}
	ids := make([]chainhash.Hash, len(msg.Txs))
	for i := range msg.Txs {
		ids[i] = msg.Txs[i].TxID
		if tx := msg.Txs[i].Tx; tx != nil && tx.TxHash() != ids[i] {
			m.mtx.Unlock()
			return errMpTxs
		}
	}
	if uint32(len(msg.Txs)) != iv.txCount || wire.MpIntervalHash(ids) != iv.hash {
		m.mtx.Unlock()
		return errMpTxs
	}
	m.lastTxs = m.now()

	// The feed answers in order, so the requests before this one are
	// finished, and so is this one with its last interval.
	req := iv.request
	matched := iv.matched
	iv.state = intervalDone
	iv.request = nil
	iv.matched = nil
	if !req.answered || msg.Seq > req.top {
		req.answered, req.top = true, msg.Seq
	}
	for m.requests[0] != req {
		m.finish()
	}
	if msg.Seq == req.last {
		m.finish()
	}
	var txs []*bchutil.Tx
	for i := range msg.Txs {
		if msg.Txs[i].Tx != nil {
			txs = append(txs, bchutil.NewTx(msg.Txs[i].Tx))
		}
	}
	m.mtx.Unlock()

	for _, tx := range txs {
		m.deliver(tx)
	}
	if len(matched) == 0 || m.holds == nil {
		return nil
	}
	for _, tx := range msg.Txs {
		if m.holds(tx, matched) {
			return nil
		}
	}
	return errMpTxsNoMatch
}
