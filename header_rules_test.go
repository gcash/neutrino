package neutrino

import (
	"testing"
	"time"

	"github.com/gcash/bchd/chaincfg/chainhash"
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
	limit := start.Add(24 * time.Hour)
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
			if err := bm.checkHeaderSanity(header, limit, reorg); err != nil {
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
			err := bm.checkHeaderSanity(header, limit, reorg)
			if (err == nil) != test.valid {
				t.Errorf("reorg %v: header at %d minutes: %v, want "+
					"valid %v", reorg, test.minutes, err, test.valid)
			}
		}
	}
}
