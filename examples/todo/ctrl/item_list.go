package ctrl

import (
	"github.com/waybeams/waybeams/examples/todo/model"
	"github.com/waybeams/waybeams/pkg/ctrl"
	"github.com/waybeams/waybeams/pkg/opts"
	"github.com/waybeams/waybeams/pkg/spec"
)

// itemListMinHeight keeps the empty list visible as a drop zone. It is
// intentionally small so a short list does not reserve space it does not
// need; the list grows with its content up to the available window height.
const itemListMinHeight = 60.0

func ItemList(appModel *model.App, options ...spec.Option) spec.ReadWriter {
	return ctrl.VBox(
		opts.Key("Todo Items"),
		// FlexHeight lets the list absorb leftover vertical space when the
		// window is taller than the content, while MaxHeight prevents the
		// growing list from pushing the footer past the bottom edge.
		opts.FlexHeight(1),
		opts.MinHeight(itemListMinHeight),
		opts.FlexWidth(1),
		opts.BgColor(0xeeeeeeff),
		opts.Childrenf(func() []spec.ReadWriter {
			result := []spec.ReadWriter{}
			for index, itemModel := range appModel.CurrentItems() {
				result = append(result, ItemSpec(itemModel, index))
			}
			return result
		}),
		opts.Bag(options...),
	)
}
