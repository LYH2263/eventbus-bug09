package eventbus_test

import (
	"context"
	"testing"

	"github.com/LYH2263/go-eventbus"
	"github.com/LYH2263/go-eventbus/internal/ack"
)

func TestBug09_PublishRegistersAck(t *testing.T) {
	h := eventbus.New()
	defer h.Close()
	subID, err := h.Subscribe(context.Background(), "billing/invoice", func(env *eventbus.Envelope) error {
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = subID
	eventID, err := h.Publish(context.Background(), "billing/invoice", []byte("inv"))
	if err != nil {
		t.Fatal(err)
	}
	did := ack.DeliveryID(eventID, subID)
	if err := h.Ack(context.Background(), did); err != nil {
		t.Fatalf("ack should succeed when publish registers pending: %v", err)
	}
}
