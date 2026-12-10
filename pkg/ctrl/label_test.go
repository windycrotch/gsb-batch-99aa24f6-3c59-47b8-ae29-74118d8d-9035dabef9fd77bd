package ctrl_test

import (
	"testing"

	"github.com/waybeams/assert"
	"github.com/waybeams/waybeams/pkg/ctrl"
	"github.com/waybeams/waybeams/pkg/env/fake"
	"github.com/waybeams/waybeams/pkg/env/nano"
	"github.com/waybeams/waybeams/pkg/layout"
	"github.com/waybeams/waybeams/pkg/opts"
	"github.com/waybeams/waybeams/pkg/spec"
)

func TestLabel(t *testing.T) {
	t.Run("Measured", func(t *testing.T) {
		label := ctrl.Label(
			opts.FontSize(24),
			opts.FontFace("Roboto"),
			opts.Text("Hello World"))

		assert.NotNil(label)
		s := nano.NewWithRoboto()
		layout.Layout(label, s)

		// Metrics are produced by the pure-Go sfnt font parser used by the
		// headless surface, so these are real, reproducible Roboto measurements
		// rather than values tied to a native rasterizer version.
		assert.Equal(label.Width(), 125)
		assert.Equal(label.Height(), 29)
	})

	t.Run("Component measure includes ascenders and descenders", func(t *testing.T) {
		var create = func() spec.ReadWriter {
			return ctrl.HBox(
				opts.BgColor(0x333333ff),
				opts.StrokeColor(0x000000ff),
				opts.StrokeSize(1),
				opts.Child(ctrl.Label(opts.Text("a"))), // vertically thin
				opts.Child(ctrl.Label(opts.Text("b"))), // ascender
				opts.Child(ctrl.Label(opts.Text("y"))), // lowercase descender
				opts.Child(ctrl.Label(opts.Text("A"))), // uppercase full size
				opts.Child(ctrl.Label(opts.Text("Q"))), // uppercase descender
			)
		}

		root := create()

		s := nano.NewWithRoboto()
		layout.Layout(root, s)

		kids := root.Children()
		// Every label occupies the font's full line height (29px); widths
		// reflect the real per-glyph advances from the sfnt parser.
		assert.Equal(kids[0].Width(), 13, "one.w")
		assert.Equal(kids[0].Height(), 29, "one.h")

		assert.Equal(kids[1].Width(), 13, "two.w")
		assert.Equal(kids[1].Height(), 29, "two.h")

		assert.Equal(kids[2].Width(), 11, "three.w")
		assert.Equal(kids[2].Height(), 29, "three.h")

		assert.Equal(kids[3].Width(), 16, "four.w")
		assert.Equal(kids[3].Height(), 29, "four.h")

		assert.Equal(kids[4].Width(), 17, "five.w")
		assert.Equal(kids[4].Height(), 29, "five.h")

		// Draw a single letter and verify the measured pen position:
		fakeSurface := fake.NewSurface()
		layout.Draw(root.ChildAt(0), fakeSurface)
		cmds := fakeSurface.GetCommands()

		assert.Equal(len(cmds), 4)
		assert.Equal(cmds[1].Name, "SetFontFace")
		args := cmds[3].Args
		assert.Equal(args[0], -1)
		assert.Equal(args[1], 13)
		assert.Equal(args[2], "a")
	})
}
