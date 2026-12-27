package neutrino

import (
	"sort"
	"time"

	"github.com/gcash/bchd/blockchain"
	"github.com/gcash/bchd/wire"
	"github.com/gcash/neutrino/headerfs"
	"github.com/gcash/neutrino/headerlist"
)

// upgrade2027Active returns whether the blocks after one with the passed median
// time past are the 1-minute blocks of the 2027 upgrade, CHIP-2025-03.
func (b *blockManager) upgrade2027Active(medianTime time.Time) bool {
	return blockchain.Upgrade2027Active(
		medianTime.Unix(), b.server.chainParams.Upgrade2027ActivationTime,
	)
}

// upgrade2027Schedule returns the target intervals of the blocks of the branch
// that ends with lastNode, for the block after it.  The node must be in the header
// list or the reorg list.
func (b *blockManager) upgrade2027Schedule(lastNode *headerlist.Node) (
	blockchain.TickSchedule, error) {

	next := lastNode.Height + 1
	if !b.upgrade2027Active(pastMedianTime(lastNode)) {
		return blockchain.NewTickSchedule(next, 0, false), nil
	}

	// Headers are mostly asked about one after the other, and one has the
	// activation block of the header before it.  The hashes tell branches
	// apart, so what's kept of one is never used for another.
	hash := lastNode.Header.BlockHash()
	if b.upgrade2027Tip != hash && b.upgrade2027Tip != lastNode.Header.PrevBlock {
		height, err := b.findUpgrade2027Activation(lastNode)
		if err != nil {
			return blockchain.TickSchedule{}, err
		}
		b.upgrade2027Height = height
	}
	b.upgrade2027Tip = hash

	return blockchain.NewTickSchedule(next, b.upgrade2027Height, true), nil
}

// findUpgrade2027Activation returns the height of the activation block of the
// branch that ends with node, after which its blocks are 1-minute ones: the first
// block whose median time past reached the activation time.  The median time never
// goes back along a branch, as checkHeaderSanity has it, so the blocks from the
// activation block on, and only those, have reached it.
func (b *blockManager) findUpgrade2027Activation(node *headerlist.Node) (int32, error) {
	// The end of the branch may not be stored yet, or be in the reorg list,
	// so go back through the list first.
	for prev := node.Prev(); prev != nil; prev = node.Prev() {
		headers := medianHeaders(prev)
		if len(headers) < headerfs.MedianTimeBlocks &&
			int(prev.Height) >= len(headers) {

			// The list doesn't go back far enough for its median.
			break
		}
		if !b.upgrade2027Active(medianTime(headers)) {
			return node.Height, nil
		}
		node = prev
	}

	// The headers before the list are stored.
	var storeErr error
	height := sort.Search(int(node.Height), func(height int) bool {
		if storeErr != nil {
			return true
		}
		var headers []*wire.BlockHeader
		for h := height; h >= 0 && len(headers) < headerfs.MedianTimeBlocks; h-- {
			header, err := b.server.BlockHeaders.FetchHeaderByHeight(uint32(h))
			if err != nil {
				storeErr = err
				return true
			}
			headers = append(headers, header)
		}
		return b.upgrade2027Active(medianTime(headers))
	})
	return int32(height), storeErr
}
