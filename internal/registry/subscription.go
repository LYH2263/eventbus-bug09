package registry

// Subscription binds a pattern to a handler.
type Subscription struct {
	ID      string
	Pattern string
	Handler Handler
	Active  bool
}
