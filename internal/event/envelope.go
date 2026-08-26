package event

import (
	"crypto/rand"
	"encoding/hex"
	"time"
)

// Envelope is the internal event representation.
type Envelope struct {
	ID        string
	Topic     string
	Payload   []byte
	Metadata  map[string]string
	CreatedAt time.Time
}

func NewEnvelope(topic string, payload []byte, meta map[string]string) *Envelope {
	id := randomID()
	cp := append([]byte(nil), payload...)
	m := map[string]string{}
	for k, v := range meta {
		m[k] = v
	}
	return &Envelope{
		ID:        id,
		Topic:     topic,
		Payload:   cp,
		Metadata:  m,
		CreatedAt: time.Now(),
	}
}

func randomID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
