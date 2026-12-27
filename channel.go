package pusher

import (
	"encoding/json"
	"fmt"
	"sync"
)

// EventHandler is called with the raw JSON payload of an event.
type EventHandler func(data []byte)

// SubscriptionState reflects a Channel's current lifecycle state.
type SubscriptionState int

const (
	StateUnsubscribed SubscriptionState = iota
	StateSubscribing
	StateSubscribed
	StateFailed
)

func (s SubscriptionState) String() string {
	switch s {
	case StateUnsubscribed:
		return "unsubscribed"
	case StateSubscribing:
		return "subscribing"
	case StateSubscribed:
		return "subscribed"
	case StateFailed:
		return "failed"
	default:
		return "unknown"
	}
}

// Channel represents a subscription to a single Pusher/Reverb channel. Use
// Client.Subscribe / Client.Presence / Client.Private to obtain one. Safe
// for concurrent use.
type Channel struct {
	Name string

	client *Client

	mu       sync.RWMutex
	state    SubscriptionState
	handlers map[string][]EventHandler
	subWait  chan error // closed/sent-to once when subscription succeeds/fails

	// Presence-only state.
	members     map[string]json.RawMessage
	myID        string
	onMemberAdd func(PresenceMember)
	onMemberRem func(PresenceMember)
}

func newChannel(c *Client, name string) *Channel {
	return &Channel{
		Name:     name,
		client:   c,
		handlers: make(map[string][]EventHandler),
		members:  make(map[string]json.RawMessage),
	}
}

// State returns the channel's current subscription state.
func (ch *Channel) State() SubscriptionState {
	ch.mu.RLock()
	defer ch.mu.RUnlock()
	return ch.state
}

// IsSubscribed reports whether the channel is currently subscribed.
func (ch *Channel) IsSubscribed() bool { return ch.State() == StateSubscribed }

// Bind registers a handler for the given event name on this channel.
// Multiple handlers may be bound to the same event; all are called in
// registration order. Returns the channel for chaining.
func (ch *Channel) Bind(event string, handler EventHandler) *Channel {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.handlers[event] = append(ch.handlers[event], handler)
	return ch
}

// Unbind removes all handlers for the given event name. If event is "",
// all handlers on the channel are removed.
func (ch *Channel) Unbind(event string) *Channel {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	if event == "" {
		ch.handlers = make(map[string][]EventHandler)
		return ch
	}
	delete(ch.handlers, event)
	return ch
}

// OnMemberAdded registers a callback fired whenever a member joins this
// presence channel. Only meaningful for presence-* channels.
func (ch *Channel) OnMemberAdded(fn func(PresenceMember)) *Channel {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.onMemberAdd = fn
	return ch
}

// OnMemberRemoved registers a callback fired whenever a member leaves this
// presence channel. Only meaningful for presence-* channels.
func (ch *Channel) OnMemberRemoved(fn func(PresenceMember)) *Channel {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.onMemberRem = fn
	return ch
}

// Members returns a snapshot of the current presence channel members,
// keyed by user id. Empty for non-presence channels or before the
// subscription has succeeded.
func (ch *Channel) Members() map[string]json.RawMessage {
	ch.mu.RLock()
	defer ch.mu.RUnlock()
	out := make(map[string]json.RawMessage, len(ch.members))
	for k, v := range ch.members {
		out[k] = v
	}
	return out
}

// MyID returns the current connection's own user id within this presence
// channel, as given in the channel_data of the auth response. It is "" for
// non-presence channels and before the channel was authorized.
func (ch *Channel) MyID() string {
	ch.mu.RLock()
	defer ch.mu.RUnlock()
	return ch.myID
}

// Trigger sends a client event (must be prefixed "client-") on this
// channel. Only valid on private/presence channels the server has
// configured to allow client events, and only while subscribed.
func (ch *Channel) Trigger(event string, data interface{}) error {
	if len(event) < len(ClientEventPrefix) || event[:len(ClientEventPrefix)] != ClientEventPrefix {
		return fmt.Errorf("pusher: client event name must start with %q, got %q", ClientEventPrefix, event)
	}
	if !isPrivateChannel(ch.Name) && !isPresenceChannel(ch.Name) {
		return fmt.Errorf("pusher: client events can only be triggered on private/presence channels, not %q", ch.Name)
	}
	if !ch.IsSubscribed() {
		return fmt.Errorf("pusher: cannot trigger client event, channel %q is not subscribed", ch.Name)
	}
	return ch.client.send(clientEventMessage{Event: event, Data: data, Channel: ch.Name})
}

func (ch *Channel) dispatch(event string, data []byte) {
	ch.mu.RLock()
	hs := append([]EventHandler(nil), ch.handlers[event]...)
	ch.mu.RUnlock()
	for _, h := range hs {
		h(data)
	}
}

func (ch *Channel) setState(s SubscriptionState) {
	ch.mu.Lock()
	ch.state = s
	ch.mu.Unlock()
}

func (ch *Channel) handleSubscriptionSucceeded(data []byte) {
	if isPresenceChannel(ch.Name) {
		var pd presenceSubscriptionData
		if err := json.Unmarshal(data, &pd); err == nil {
			ch.mu.Lock()
			ch.members = make(map[string]json.RawMessage, len(pd.Presence.Hash))
			for id, info := range pd.Presence.Hash {
				ch.members[id] = info
			}
			ch.mu.Unlock()
		}
	}
	ch.setState(StateSubscribed)
	ch.mu.Lock()
	waiter := ch.subWait
	ch.subWait = nil
	ch.mu.Unlock()
	if waiter != nil {
		close(waiter)
	}
	ch.dispatch(eventSubscriptionSucceeded, data)
}

func (ch *Channel) handleSubscriptionError(data []byte) {
	ch.setState(StateFailed)
	err := &PusherError{Message: string(data)}
	var pe PusherError
	if jsonErr := json.Unmarshal(data, &pe); jsonErr == nil && pe.Message != "" {
		err = &pe
	}
	ch.mu.Lock()
	waiter := ch.subWait
	ch.subWait = nil
	ch.mu.Unlock()
	if waiter != nil {
		ch.client.pendingErr(waiter, err)
	}
	ch.dispatch(eventSubscriptionError, data)
}

func (ch *Channel) handleMemberAdded(data []byte) {
	var m presenceMemberData
	if err := json.Unmarshal(data, &m); err != nil {
		return
	}
	ch.mu.Lock()
	ch.members[string(m.UserID)] = m.UserInfo
	cb := ch.onMemberAdd
	ch.mu.Unlock()
	if cb != nil {
		cb(PresenceMember{UserID: string(m.UserID), UserInfo: m.UserInfo})
	}
}

func (ch *Channel) handleMemberRemoved(data []byte) {
	var m presenceMemberData
	if err := json.Unmarshal(data, &m); err != nil {
		return
	}
	ch.mu.Lock()
	info := ch.members[string(m.UserID)]
	delete(ch.members, string(m.UserID))
	cb := ch.onMemberRem
	ch.mu.Unlock()
	if cb != nil {
		cb(PresenceMember{UserID: string(m.UserID), UserInfo: info})
	}
}
