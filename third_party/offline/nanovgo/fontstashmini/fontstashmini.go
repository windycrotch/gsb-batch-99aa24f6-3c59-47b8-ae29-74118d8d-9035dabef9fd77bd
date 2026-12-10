// Package fontstashmini is a local, headless re-implementation of the subset
// of github.com/shibukawa/nanovgo/fontstashmini consumed by this repository.
//
// The upstream package rasterizes TrueType fonts into a GPU texture atlas.
// That cannot run in a headless, GPU-free environment, so this implementation
// keeps the same FontStash API but computes glyph advances, bounds and
// vertical metrics in pure Go by parsing the actual TrueType font with
// golang.org/x/image/font/sfnt. Layout metrics are therefore real font
// metrics rather than an approximation, while no rasterization occurs.
package fontstashmini

import (
	"fmt"
	"os"

	"golang.org/x/image/font"
	"golang.org/x/image/font/sfnt"
	"golang.org/x/image/math/fixed"
)

// FONSAlign is a bitmask selecting text alignment.
type FONSAlign int

// Alignment constants matching the upstream identities.
const (
	ALIGN_LEFT FONSAlign = 1 << iota
	ALIGN_CENTER
	ALIGN_RIGHT
	ALIGN_TOP
	ALIGN_MIDDLE
	ALIGN_BOTTOM
)

// FontStash is a headless font metric source backed by a parsed sfnt font.
type FontStash struct {
	atlasWidth  int
	atlasHeight int
	size        float32
	align       FONSAlign
	fontName    string
	fontPath    string
	parsed      *sfnt.Font
	buf         sfnt.Buffer
}

// New creates a headless font stash with the requested atlas dimensions.
func New(width, height int) *FontStash {
	return &FontStash{atlasWidth: width, atlasHeight: height}
}

// AddFont registers and parses the font at path. A parse failure (for example
// a missing file in a restricted environment) panics with a clear message,
// mirroring the upstream behavior of surfacing an unusable font immediately.
func (f *FontStash) AddFont(name, path string) int {
	f.fontName = name
	f.fontPath = path

	data, err := os.ReadFile(path)
	if err != nil {
		panic(fmt.Sprintf("fontstashmini: unable to read font %q: %v", path, err))
	}
	parsed, err := sfnt.Parse(data)
	if err != nil {
		panic(fmt.Sprintf("fontstashmini: unable to parse font %q: %v", path, err))
	}
	f.parsed = parsed
	return 0
}

// SetSize sets the active font size in pixels (pixels per em).
func (f *FontStash) SetSize(size float32) {
	f.size = size
}

// SetAlign sets the active text alignment.
func (f *FontStash) SetAlign(align FONSAlign) {
	f.align = align
}

// ppem converts the active font size to sfnt's fixed-point pixels-per-em.
func (f *FontStash) ppem() fixed.Int26_6 {
	return fixed.I(int(f.activeSize()))
}

// VerticalMetrics returns the parsed font's ascender, descender and line
// height for the active font size, rounded to whole pixels.
func (f *FontStash) VerticalMetrics() (ascender, descender, lineHeight float32) {
	if f.parsed == nil {
		size := f.activeSize()
		return size * 0.8, size * 0.2, size
	}
	metrics, err := f.parsed.Metrics(&f.buf, f.ppem(), font.HintingFull)
	if err != nil {
		size := f.activeSize()
		return size * 0.8, size * 0.2, size
	}
	return round26_6(metrics.Ascent), round26_6(metrics.Descent), round26_6(metrics.Height)
}

// TextBounds measures value at the pen position (x, y) using the parsed font's
// glyph advances and bounds. It returns the advance width and a four-element
// bounds array [minX, minY, maxX, maxY].
func (f *FontStash) TextBounds(x, y float32, value string) (width float32, bounds [4]float32) {
	if f.parsed == nil {
		return f.fallbackBounds(x, y, value)
	}

	ppem := f.ppem()
	var minX, minY, maxX, maxY, advance float32
	penX := fixed.I(int(x))
	haveBounds := false
	var prev sfnt.GlyphIndex

	for i, r := range value {
		glyph, err := f.parsed.GlyphIndex(&f.buf, r)
		if err != nil {
			continue
		}
		if i > 0 {
			if kern, err := f.parsed.Kern(&f.buf, prev, glyph, ppem, font.HintingFull); err == nil {
				penX += kern
			}
		}
		prev = glyph

		gAdvance, err := f.parsed.GlyphAdvance(&f.buf, glyph, ppem, font.HintingFull)
		if err == nil {
			penX += gAdvance
		}

		rect, _, err := f.parsed.GlyphBounds(&f.buf, glyph, ppem, font.HintingFull)
		if err == nil {
			// GlyphBounds is reported relative to the glyph origin; offset by
			// the running pen position (excluding this glyph's own advance).
			originX := float32((penX - gAdvance).Round())
			gx0 := originX + float32(rect.Min.X.Round())
			gy0 := y + float32(rect.Min.Y.Round())
			gx1 := originX + float32(rect.Max.X.Round())
			gy1 := y + float32(rect.Max.Y.Round())
			if !haveBounds {
				minX, maxX, minY, maxY = gx0, gx1, gy0, gy1
				haveBounds = true
			} else {
				if gx0 < minX {
					minX = gx0
				}
				if gx1 > maxX {
					maxX = gx1
				}
				if gy0 < minY {
					minY = gy0
				}
				if gy1 > maxY {
					maxY = gy1
				}
			}
		}
		advance = float32(penX.Round()) - x
	}

	if !haveBounds {
		return f.fallbackBounds(x, y, value)
	}
	bounds = [4]float32{minX, minY, maxX, maxY}
	return advance, bounds
}

// fallbackBounds provides deterministic metrics when no font was parsed, so
// callers never crash in environments without font files.
func (f *FontStash) fallbackBounds(x, y float32, value string) (float32, [4]float32) {
	size := f.activeSize()
	advance := size * 0.5
	w := float32(int(advance*float32(len([]rune(value))) + 0.5))
	bounds := [4]float32{x - 1, y - size, x + w, y + size * 0.2}
	return w, bounds
}

// round26_6 converts a fixed.Int26_6 to a rounded float32 pixel value.
func round26_6(v fixed.Int26_6) float32 {
	return float32(v.Round())
}

// activeSize returns the configured size, falling back to one pixel.
func (f *FontStash) activeSize() float32 {
	if f.size <= 0 {
		return 1
	}
	return f.size
}
