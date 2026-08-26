package console

import (
	"encoding/json"
	"io"
	"net/http"
)

type publishReq struct {
	Topic   string            `json:"topic"`
	Payload string            `json:"payload"`
	Meta    map[string]string `json:"meta"`
}

func (s *Server) handlePublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var req publishReq
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	id, err := s.hub.PublishWithMeta(r.Context(), req.Topic, []byte(req.Payload), req.Meta)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	writeJSON(w, map[string]string{"event_id": id})
}
