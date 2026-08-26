package router

// Matcher provides dedupe and ordering helpers.
type Matcher struct{}

func NewMatcher() *Matcher { return &Matcher{} }

func (m *Matcher) Dedupe(ids []string) []string {
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}
