package layout

import (
	"math"

	"github.com/waybeams/waybeams/pkg/spec"
)

// These entities are stateless bags of hooks that allow us to apply
// the exact same layout rules on both supported axes.
var hDelegate *horizontalDelegate
var vDelegate *verticalDelegate

// Instantiate each delegate once the declarations are ready
// TODO(lbayes): These have been made stateless, refactor into a module?
func init() {
	hDelegate = &horizontalDelegate{}
	vDelegate = &verticalDelegate{}
}

// resetTree clears geometry that a layout pass derives (positions, actual
// and content/children dimensions). It deliberately preserves the width and
// height input fields: those carry option-configured sizes or the window
// dimensions and must remain stable across re-layouts. Clearing derived
// state guarantees a re-layout (window resize, data change) cannot inherit
// stale positions or dimensions, which prevents cumulative drift across
// repeated resizes.
func resetTree(r spec.ReadWriter) {
	r.SetX(0)
	r.SetY(0)
	r.SetActualWidth(0)
	r.SetActualHeight(0)
	r.SetChildrenWidth(0)
	r.SetChildrenHeight(0)
	r.SetContentWidth(0)
	r.SetContentHeight(0)
	for _, child := range r.Children() {
		resetTree(child)
	}
}

// Measure the provided tree, using leaf-first traversal.
func Measure(r spec.ReadWriter, s spec.Surface) {
	// Leaf first traversal
	for _, child := range r.Children() {
		Measure(child, s)
	}
	if r.IsMeasured() {
		// Ask the Spec to measure itself, which will update the size or
		// size boundaries depending on the implementation.
		r.Measure(s)
	}
}

// Layout positions and sizes the provided control and all of its children
// through deterministic phases:
//
//  1. resetTree  — discard derived geometry from any previous pass.
//  2. Measure    — resolve intrinsic text/content metrics leaf-first.
//  3. sizeTree   — bottom-up natural sizing (shrink-to-fit, growing with
//     content) followed by top-down flex resolution against the real space
//     each parent can provide.
//  4. clipTree   — enforce the window-sized root bound so a content-heavy
//     descendant can never push later siblings (the footer) out of view.
//  5. positionAll— bottom-up placement and content/actual dimension updates.
//
// Every phase is a pure function of the current tree and the window size, so
// the same inputs always produce the same geometry in a single reflow.
func Layout(r spec.ReadWriter, s spec.Surface) spec.ReadWriter {
	s = spec.NewOffsetSurface(r, s)
	resetTree(r)
	Measure(r, s)
	if r.ChildCount() == 0 {
		return r
	}
	sizeTree(r, hDelegate.Size(r), vDelegate.Size(r))
	// Enforce the window-sized root as the outermost bound. Each axis is
	// clipped only when the root carries an explicit size on that axis, so a
	// tree bounded in height but shrink-to-fit in width keeps its
	// content-derived widths. A root with no explicit size is a standalone
	// shrink-to-fit tree and is left untouched.
	if r.ExplicitWidth() > 0 || r.ExplicitHeight() > 0 {
		clipToRootAxis(r, r.ExplicitWidth() > 0, r.ExplicitHeight() > 0)
	}
	positionAll(r)
	return r
}

// clipToRootAxis constrains flow-layout descendants so a content-heavy list
// cannot push later siblings past the window edge. Each axis is clipped only
// when the root carries an explicit size on that axis, so a tree bounded in
// height but shrink-to-fit in width keeps its content-derived widths. Stack
// (overlay) containers always retain grow-to-fit behavior. Minimum sizes are
// always honored. boundW/boundH carry the root's per-axis clipping flags down
// the tree.
func clipToRootAxis(d spec.ReadWriter, boundW, boundH bool) {
	kids := getNotExcludedFromLayoutChildren(d)
	if len(kids) == 0 {
		return
	}

	hContent := math.Max(0, hDelegate.Size(d)-hDelegate.Padding(d))
	vContent := math.Max(0, vDelegate.Size(d)-vDelegate.Padding(d))

	switch d.LayoutType() {
	case spec.VerticalFlowLayoutType:
		primary := vContent
		if d.Gutter() > 0 && len(kids) > 1 {
			primary -= d.Gutter() * float64(len(kids)-1)
		}
		for _, child := range kids {
			if boundH && vDelegate.Size(child) > primary {
				vDelegate.SetSize(child, math.Max(primary, child.MinHeight()))
			}
			if boundW && hDelegate.Size(child) > hContent {
				hDelegate.SetSize(child, math.Max(hContent, child.MinWidth()))
			}
			primary -= vDelegate.Size(child)
			if primary < 0 {
				primary = 0
			}
			clipToRootAxis(child, boundW, boundH)
		}
	case spec.HorizontalFlowLayoutType:
		primary := hContent
		if d.Gutter() > 0 && len(kids) > 1 {
			primary -= d.Gutter() * float64(len(kids)-1)
		}
		for _, child := range kids {
			if boundW && hDelegate.Size(child) > primary {
				hDelegate.SetSize(child, math.Max(primary, child.MinWidth()))
			}
			if boundH && vDelegate.Size(child) > vContent {
				vDelegate.SetSize(child, math.Max(vContent, child.MinHeight()))
			}
			primary -= hDelegate.Size(child)
			if primary < 0 {
				primary = 0
			}
			clipToRootAxis(child, boundW, boundH)
		}
	default:
		// Stack and unlaid-out containers keep grow-to-fit behavior; only
		// descend so nested flow regions are still bounded.
		for _, child := range kids {
			clipToRootAxis(child, boundW, boundH)
		}
	}
}

// None Layout will prevent any automated layout from the current node through all children.
func None(delegate Delegate, d spec.ReadWriter) (childrenSize float64) {
	return delegate.Size(d)
}

// sizeTree assigns sizes in two traversals. First every node gets its
// natural, content-driven size bottom-up (containers shrink-wrap their
// static content and grow to fit it). Then flexible nodes are resolved
// top-down against the actual space remaining inside each parent after its
// static siblings are reserved.
func sizeTree(d spec.ReadWriter, hAvail, vAvail float64) {
	naturalSize(d)
	resolveFlex(d, hAvail, vAvail)
	for _, child := range d.Children() {
		if !child.ExcludeFromLayout() {
			sizeTree(child, hDelegate.Size(child), vDelegate.Size(child))
		}
	}
}

// naturalSize assigns the intrinsic size of a node and its subtree, growing
// containers to fit their static content. Flexible children contribute no
// intrinsic space along their flex axis (they are resolved later), but their
// cross-axis natural size still participates.
func naturalSize(d spec.ReadWriter) {
	for _, child := range d.Children() {
		naturalSize(child)
	}
	if d.ChildCount() == 0 {
		return
	}

	switch d.LayoutType() {
	case spec.StackLayoutType:
		var maxW, maxH float64
		for _, child := range getLayoutableChildren(d) {
			maxW = math.Max(maxW, hDelegate.Size(child))
			maxH = math.Max(maxH, vDelegate.Size(child))
		}
		d.SetChildrenWidth(maxW)
		d.SetChildrenHeight(maxH)
	case spec.VerticalFlowLayoutType:
		var h, w float64
		kids := getNotExcludedFromLayoutChildren(d)
		for index, child := range kids {
			if !vDelegate.IsFlexible(child) {
				if index > 0 {
					h += d.Gutter()
				}
				h += vDelegate.Size(child)
			}
			w = math.Max(w, hDelegate.Size(child))
		}
		d.SetChildrenHeight(h)
		d.SetChildrenWidth(w)
	case spec.HorizontalFlowLayoutType:
		var w, h float64
		kids := getNotExcludedFromLayoutChildren(d)
		for index, child := range kids {
			if !hDelegate.IsFlexible(child) {
				if index > 0 {
					w += d.Gutter()
				}
				w += hDelegate.Size(child)
			}
			h = math.Max(h, vDelegate.Size(child))
		}
		d.SetChildrenWidth(w)
		d.SetChildrenHeight(h)
	}

	// Containers with no explicit size shrink-wrap (and therefore grow with)
	// their content. The getters already derive size from childrenHeight/
	// childrenWidth when no explicit dimension was assigned, so there is
	// nothing to write here; explicitly sized containers keep their input.
}

// resolveFlex distributes available space among flexible children of d.
// Static siblings reserve their natural size first; the remaining content box
// is shared by flex children by weight with floor-based integer remainder
// spreading. Children constrained by a maximum boundary surrender their
// share so the routine never overshoots the available space.
func resolveFlex(d spec.ReadWriter, hAvail, vAvail float64) {
	if d.ChildCount() == 0 {
		return
	}
	kids := getNotExcludedFromLayoutChildren(d)
	switch d.LayoutType() {
	case spec.VerticalFlowLayoutType:
		distributeFlex(vDelegate, d, kids, vAvail-vDelegate.Padding(d))
		stretchCrossAxis(hDelegate, d, kids, hAvail)
	case spec.HorizontalFlowLayoutType:
		distributeFlex(hDelegate, d, kids, hAvail-hDelegate.Padding(d))
		stretchCrossAxis(vDelegate, d, kids, vAvail)
	case spec.StackLayoutType:
		vContent := vAvail - vDelegate.Padding(d)
		hContent := hAvail - hDelegate.Padding(d)
		for _, child := range kids {
			if vDelegate.IsFlexible(child) {
				vDelegate.SetSize(child, math.Max(0, vContent))
			}
			if hDelegate.IsFlexible(child) {
				hDelegate.SetSize(child, math.Max(0, hContent))
			}
		}
	}
}

// stretchCrossAxis sizes flexible children across the perpendicular axis.
// Children only stretch when the parent has an explicitly assigned cross-axis
// size (a real window/option dimension). A parent whose cross size is merely
// content-grown must not stretch its children, otherwise a narrower earlier
// sibling would be forced to the width of a wider later one — destroying the
// shrink-to-fit widths the layout otherwise derives from content.
func stretchCrossAxis(cross Delegate, d spec.ReadWriter, kids []spec.ReadWriter, crossAvail float64) {
	if !hasExplicitCrossSize(cross, d) {
		return
	}
	content := crossAvail - cross.Padding(d)
	if content <= 0 {
		return
	}
	for _, child := range kids {
		if cross.IsFlexible(child) && cross.Size(child) < content {
			cross.SetSize(child, content)
		}
	}
}

// hasExplicitCrossSize reports whether d carries a directly assigned size on
// the given axis (rather than one derived by growing to fit its children).
func hasExplicitCrossSize(cross Delegate, d spec.ReadWriter) bool {
	if cross == hDelegate {
		return d.ExplicitWidth() > 0
	}
	return d.ExplicitHeight() > 0
}

// distributeFlex resolves flexible children along a single axis.
func distributeFlex(axis Delegate, d spec.ReadWriter, kids []spec.ReadWriter, content float64) {
	if content < 0 {
		content = 0
	}
	gutter := 0.0
	if d.Gutter() > 0 && len(kids) > 1 {
		gutter = d.Gutter() * float64(len(kids)-1)
	}
	remaining := content - gutter

	type flexEntry struct {
		index  int
		weight float64
	}
	var flexible []flexEntry
	for index, child := range kids {
		if !axis.IsFlexible(child) {
			natural := axis.Size(child)
			if natural > remaining {
				natural = remaining
			}
			remaining -= natural
			if remaining < 0 {
				remaining = 0
			}
			continue
		}
		flexible = append(flexible, flexEntry{index: index, weight: axis.Flex(child)})
	}
	if len(flexible) == 0 || remaining <= 0 {
		return
	}

	flexSum := 0.0
	for _, entry := range flexible {
		flexSum += entry.weight
	}
	flexSum = math.Floor(flexSum)
	if flexSum <= 0 {
		return
	}

	unit := math.Floor(remaining / flexSum)
	allocated := make([]float64, len(flexible))
	total := 0.0
	for i, entry := range flexible {
		requested := math.Floor(entry.weight * unit)
		actual := clampToBounds(axis, kids[entry.index], requested)
		allocated[i] = actual
		total += actual
	}

	remainder := math.Floor(remaining - total)
	for remainder > 0 {
		spent := false
		for i, entry := range flexible {
			if remainder <= 0 {
				break
			}
			child := kids[entry.index]
			next := clampToBounds(axis, child, allocated[i]+1)
			if next > allocated[i] {
				allocated[i] = next
				remainder--
				spent = true
			}
		}
		if !spent {
			break
		}
	}

	for i, entry := range flexible {
		axis.SetSize(kids[entry.index], allocated[i])
	}
}

// clampToBounds applies a node's min/max boundary to a candidate size.
func clampToBounds(delegate Delegate, d spec.Reader, candidate float64) float64 {
	if max := delegate.MaxSize(d); max > 0 && candidate > max {
		candidate = max
	}
	if min := delegate.MinSize(d); min > 0 && candidate < min {
		candidate = min
	}
	return candidate
}

// positionAll performs a leaf-first traversal that places the now-sized
// children and records content/actual dimensions via the axis delegates.
func positionAll(d spec.ReadWriter) {
	for _, child := range d.Children() {
		positionAll(child)
	}
	if d.ChildCount() == 0 {
		return
	}
	hDelegate.LayoutSpec(d)
	vDelegate.LayoutSpec(d)
}

// StackOnAxis performs the positioning half of a Stack layout. Sizing is
// completed up front by sizeTree (which resolves flexible stack children
// against the parent content box), so this pass only records the content
// extent and positions children. It must not rescale: doing so would stretch
// a content-sized child to the parent's grown dimension and erase the
// shrink-to-fit widths derived earlier.
func StackOnAxis(delegate Delegate, d spec.ReadWriter) (childrenSize float64) {
	if d.ChildCount() == 0 {
		return delegate.Size(d)
	}

	childrenSize = measureStackChildren(d, delegate)
	delegate.SetChildrenSize(d, childrenSize)

	// Stack (overlay) containers grow to fit their largest child: when the
	// measured child extent exceeds the current size, expand the container
	// (including any explicit size) so alignment is computed against the
	// grown box. Stack nodes are never window-clipped by clipToRoot, so this
	// growth cannot push a windowed flow layout past its bounds.
	required := childrenSize + delegate.Padding(d)
	if required > delegate.Size(d) {
		delegate.SetSize(d, required)
	}

	stackPositionChildren(delegate, d)
	return childrenSize
}

// measureStackChildren reports the largest child extent on the delegate axis
// without mutating any child size.
func measureStackChildren(d spec.ReadWriter, delegate Delegate) float64 {
	maxSize := 0.0
	for _, child := range d.Children() {
		maxSize = math.Max(maxSize, delegate.Size(child))
	}
	return maxSize
}

// FlowOnAxis positions already-sized flow children along the delegate axis
// and reports the content extent. All sizing, flex resolution and clipping
// are completed up front by sizeTree/clipToRoot, so this pass is strictly
// placement-only: it never rescales a child, which keeps a content-sized
// sibling from being stretched to a later, wider sibling's dimensions.
func FlowOnAxis(delegate Delegate, d spec.ReadWriter) (childrenSize float64) {
	if d.ChildCount() == 0 {
		return delegate.Size(d)
	}
	childrenSize = flowPositionChildren(delegate, d)
	delegate.SetChildrenSize(d, childrenSize)
	return childrenSize
}

func notExcludedFromLayout(d spec.Reader) bool {
	return !d.ExcludeFromLayout()
}

// Collect the layoutable children of a Displayable
func getLayoutableChildren(d spec.ReadWriter) []spec.ReadWriter {
	return spec.FilteredChildren(d, notExcludedFromLayout)
}

func getNotExcludedFromLayoutChildren(d spec.ReadWriter) []spec.ReadWriter {
	return spec.FilteredChildren(d, func(child spec.Reader) bool {
		return notExcludedFromLayout(child)
	})
}

// Position the scaled children and return the new parent dimension.
func flowPositionChildren(delegate Delegate, s spec.ReadWriter) (childrenSize float64) {
	children := getNotExcludedFromLayoutChildren(s)
	paddingFirst := delegate.PaddingFirst(s)
	position := paddingFirst
	gutter := s.Gutter()
	for _, child := range children {
		delegate.SetPosition(child, position)
		position = position + delegate.Size(child) + gutter
	}
	return position - gutter - paddingFirst
}

func stackPositionChildren(delegate Delegate, d spec.ReadWriter) {
	align := delegate.Align(d)
	switch align {
	case spec.AlignLeft:
		fallthrough
	case spec.AlignTop:
		stackPositionChildrenFirst(delegate, d)
	case spec.AlignCenter:
		stackPositionChildrenCenter(delegate, d)
	default:
		stackPositionChildrenLast(delegate, d)
	}
}

func stackPositionChildrenFirst(delegate Delegate, d spec.ReadWriter) {
	pos := delegate.PaddingFirst(d)
	for _, child := range getLayoutableChildren(d) {
		delegate.SetPosition(child, pos)
	}
}

func stackPositionChildrenCenter(delegate Delegate, d spec.ReadWriter) {
	space := delegate.Size(d) - delegate.Padding(d)
	paddingFirst := delegate.PaddingFirst(d)

	for _, child := range getLayoutableChildren(d) {
		childSize := delegate.Size(child)
		pos := paddingFirst + ((space - childSize) / 2)
		delegate.SetPosition(child, pos)
	}
}

func stackPositionChildrenLast(delegate Delegate, d spec.ReadWriter) {
	last := delegate.Size(d) - delegate.PaddingLast(d)
	for _, child := range getLayoutableChildren(d) {
		pos := last - delegate.Size(child)
		delegate.SetPosition(child, pos)
	}
}
