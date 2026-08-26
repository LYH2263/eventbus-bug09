package eventbus

// Describe returns diagnostic metadata for console.
func (h *Hub) Describe() map[string]any {
	return map[string]any{
		"module":  "github.com/LYH2263/go-eventbus",
		"version": "1.0.0",
		"port":    8230,
		"components": []string{
			"Hub", "TopicRouter", "SubscriberRegistry", "AckTracker", "DLQ",
		},
	}
}
