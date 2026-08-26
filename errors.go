package eventbus

import "errors"

var (
	ErrClosed         = errors.New("eventbus: hub closed")
	ErrInvalidTopic   = errors.New("eventbus: invalid topic")
	ErrNoSubscribers  = errors.New("eventbus: no subscribers")
	ErrUnknownSub     = errors.New("eventbus: unknown subscription")
	ErrUnknownDelivery = errors.New("eventbus: unknown delivery")
	ErrAckExpired     = errors.New("eventbus: ack lease expired")
	ErrDuplicateSub   = errors.New("eventbus: duplicate subscription id")
	ErrHandlerFailed  = errors.New("eventbus: handler failed")
)
