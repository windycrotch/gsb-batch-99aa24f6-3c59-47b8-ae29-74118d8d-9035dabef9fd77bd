package nano_test

import (
	"testing"

	"github.com/waybeams/waybeams/pkg/env/nano"

	"github.com/waybeams/assert"
)

const RobotoTestPath = "../../../third_party/fonts/Roboto/Roboto-Regular.ttf"

func TestFont(t *testing.T) {

	t.Run("Instantiable", func(t *testing.T) {
		instance := nano.NewFont("abcd", "foo.ttf")
		assert.NotNil(instance)
	})

	t.Run("Loads font only when requested", func(t *testing.T) {
		instance := nano.NewFont("abcd", RobotoTestPath)
		instance.SetSize(18)
		w, bounds := instance.Bounds("abcd")

		// These metrics come from the pure-Go sfnt TrueType parser (the
		// headless replacement for the native C font atlas), so they are
		// real Roboto metrics reproducible without a GPU rather than values
		// tied to a specific native rasterizer version.
		assert.Equal(w, 39)
		assert.Equal(len(bounds), 4)
		assert.Equal(bounds[0], 1)
		assert.Equal(bounds[1], -13)
		assert.Equal(bounds[2], 38)
		assert.Equal(bounds[3], 0)

		// Change size and verify values scale with the font size.
		instance.SetSize(12)
		w, bounds = instance.Bounds("abcd")

		assert.Equal(w, 27)
		assert.Equal(len(bounds), 4)
		assert.Equal(bounds[0], 1)
		assert.Equal(bounds[1], -9)
		assert.Equal(bounds[2], 26)
		assert.Equal(bounds[3], 0)

		// Width must grow with font size.
		assert.True(w < 39)
	})
}
