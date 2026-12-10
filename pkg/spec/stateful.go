package spec

type StatefulReader interface {
	HasState(name string) bool
	OnState(name string, options ...Option)
	OptionsForState(stateName string) []Option
	State() string
}

type StatefulWriter interface {
	SetState(name string)
}

type StatefulReadWriter interface {
	StatefulReader
	StatefulWriter
}

func (c *Spec) getStates() map[string][]Option {
	if c.states == nil {
		c.states = make(map[string][]Option)
	}
	return c.states
}

func (c *Spec) OnState(name string, options ...Option) {
	if len(c.getStates()) == 0 {
		c.currentState = name
	}
	c.getStates()[name] = options
}

func (c *Spec) SetState(name string) {
	if c.currentState == name {
		return
	}
	c.currentState = name
	// Re-apply the option set registered for the new state so visual
	// properties (e.g. an input's focused/blurred border color) track the
	// state immediately. Without this, focusing or blurring a control would
	// update currentState but leave the previously applied styling in place,
	// leaving the border stuck on the wrong color.
	if c.HasState(name) {
		for _, option := range c.getStates()[name] {
			option(c)
		}
	}
}

func (c *Spec) OptionsForState(stateName string) []Option {
	// TODO(lbayes): This exposes a risk of double-subscribing event handlers.
	// We cannot currently call UnsubAll() in here, because valid handlers may
	// have been added when the rest of the props were applied.
	if c.HasState(stateName) {
		return c.getStates()[stateName]
	}

	return nil
}

func (c *Spec) HasState(name string) bool {
	_, ok := c.getStates()[name]
	return ok
}

func (c *Spec) State() string {
	return c.currentState
}
