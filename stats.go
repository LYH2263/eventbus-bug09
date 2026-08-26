package eventbus

// StatsSnapshot returns a copy of hub counters.
func (h *Hub) StatsSnapshot() Stats {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.stats
}
