package scheduler_test

import (
	"testing"

	"github.com/waybeams/assert"
)

// TestMain wires the offline assert stub into the real test run so
// assertion failures fail the process even though the helper signatures
// carry no *testing.T argument.
func TestMain(m *testing.M) {
	assert.RegisterTestingTFromMain(m)
}
