package neutrino

import (
	"os"
	"testing"

	"github.com/gcash/bchd/chaincfg"
)

// TestMain keeps the 2027 upgrade off on the simulation network, whose tests mine
// blocks at the time they run, so that they don't change rules in May 2027.  The
// bchd nodes that the tests start have it off too.
func TestMain(m *testing.M) {
	chaincfg.SimNetParams.Upgrade2027ActivationTime = 1<<48 - 1
	os.Exit(m.Run())
}
