// Package pusher is a client library for the Pusher Channels websocket
// protocol, fully compatible with both Pusher's hosted service and
// self-hosted Laravel Reverb servers (or anything else implementing the
// same protocol).
//
// Basic usage:
//
//	client := pusher.NewClient("app-key",
//		pusher.WithHost("localhost", 8080),
//		pusher.WithTLS(false),
//	)
//	if err := client.Connect(context.Background()); err != nil {
//		log.Fatal(err)
//	}
//	defer client.Disconnect()
//
//	ch, err := client.Subscribe(context.Background(), "my-channel")
//	if err != nil {
//		log.Fatal(err)
//	}
//	ch.Bind("my-event", func(data []byte) {
//		fmt.Println("got event:", string(data))
//	})
package pusher

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ConnectionState reflects the Client's overall websocket connection
// lifecycle.
type ConnectionState int

const (
	Disconnected ConnectionState = iota
	Connecting
	Connected
	Reconnecting
	Closed
)

func (s ConnectionState) String() string {
	switch s {
	case Disconnected:
		return "disconnected"
	case Connecting:
		return "connecting"
	case Connected:
		return "connected"
	case Reconnecting:
		return "reconnecting"
	case Closed:
		return "closed"
	default:
		return "unknown"
	}
}

// ConnectionStateHandler is called whenever the client's connection state changes.
type ConnectionStateHandler func(old, new ConnectionState)

// GlobalEventHandler receives every event, on every channel, plus
// connection-level events (channel will be "" for the latter).
type GlobalEventHandler func(channel, event string, data []byte)

// Client is a Pusher/Reverb protocol websocket client. Create one with
// NewClient. A Client is safe for concurrent use.
type Client struct {
	cfg *Config

	mu       sync.RWMutex
	conn     *websocket.Conn
	state    ConnectionState
	socketID string
	channels map[string]*Channel

	stateHandlers  []ConnectionStateHandler
	globalHandlers []GlobalEventHandler

	writeMu sync.Mutex // serializes writes to conn

	closeOnce sync.Once
	closeCh   chan struct{} // closed when Disconnect is called (stops reconnect loop)

	activityTimeout time.Duration

	// generation increments on each (re)connect so stale readPump/pingLoop
	// goroutines from a previous connection know to exit.
	generation int
}

// NewClient creates a new Client for the given app key. Use options such
// as WithHost, WithCluster, WithAuthURL, WithAppSecret, etc. to configure it.
func NewClient(key string, opts ...Option) *Client {
	cfg := defaultConfig(key, opts...)
	return &Client{
		cfg:             cfg,
		channels:        make(map[string]*Channel),
		closeCh:         make(chan struct{}),
		activityTimeout: cfg.ActivityTimeout,
		state:           Disconnected,
	}
}

// OnStateChange registers a callback invoked whenever the connection state changes.
func (c *Client) OnStateChange(fn ConnectionStateHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stateHandlers = append(c.stateHandlers, fn)
}

// BindGlobal registers a handler invoked for every event received on every
// channel (and connection-level events, with channel == "").
func (c *Client) BindGlobal(fn GlobalEventHandler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.globalHandlers = append(c.globalHandlers, fn)
}

// State returns the current connection state.
func (c *Client) State() ConnectionState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state
}

// SocketID returns the current connection's socket id, or "" if not connected.
func (c *Client) SocketID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.socketID
}

func (c *Client) setState(s ConnectionState) {
	c.mu.Lock()
	old := c.state
	c.state = s
	handlers := append([]ConnectionStateHandler(nil), c.stateHandlers...)
	c.mu.Unlock()
	if old == s {
		return
	}
	for _, h := range handlers {
		h(old, s)
	}
}

// Connect dials the websocket server and blocks until the connection is
// established (pusher:connection_established received) or ctx is done. If
// auto-reconnect is enabled (default), the client will keep reconnecting
// in the background after this call returns, until Disconnect is called.
func (c *Client) Connect(ctx context.Context) error {
	c.mu.Lock()
	if c.state == Connected || c.state == Connecting {
		c.mu.Unlock()
		return ErrAlreadyConnected
	}
	c.mu.Unlock()

	established := make(chan error, 1)
	if err := c.dial(established); err != nil {
		return err
	}

	select {
	case err := <-established:
		if err != nil {
			return err
		}
	case <-ctx.Done():
		return ctx.Err()
	}

	if *c.cfg.EnableAutoReconnect {
		go c.reconnectSupervisor()
	}
	return nil
}

// dial performs a single connection attempt. On success it starts the
// read pump and ping loop, and sends nil on `established` once
// pusher:connection_established is received (or an error otherwise).
func (c *Client) dial(established chan<- error) error {
	c.setState(Connecting)
	c.cfg.Logger.Infof("dialing %s", c.cfg.wsURL())

	dialer := websocket.Dialer{HandshakeTimeout: c.cfg.DialTimeout}
	conn, _, err := dialer.Dial(c.cfg.wsURL(), nil)
	if err != nil {
		c.setState(Disconnected)
		return fmt.Errorf("pusher: dial failed: %w", err)
	}

	c.mu.Lock()
	c.conn = conn
	c.generation++
	gen := c.generation
	c.mu.Unlock()

	go c.readPump(gen, established)
	return nil
}

// Disconnect closes the connection and stops any reconnect loop. Safe to
// call multiple times.
func (c *Client) Disconnect() {
	c.closeOnce.Do(func() {
		close(c.closeCh)
	})
	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.mu.Unlock()
	if conn != nil {
		_ = conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
			time.Now().Add(2*time.Second))
		_ = conn.Close()
	}
	c.setState(Closed)
}

// reconnectSupervisor watches for the connection dying and re-dials with
// exponential backoff until Disconnect() is called.
func (c *Client) reconnectSupervisor() {
	backoff := c.cfg.MinReconnectDelay
	for {
		<-c.disconnectedSignal()
		select {
		case <-c.closeCh:
			return
		default:
		}

		c.setState(Reconnecting)
		c.cfg.Logger.Infof("reconnecting in %s", backoff)

		select {
		case <-time.After(backoff):
		case <-c.closeCh:
			return
		}

		established := make(chan error, 1)
		if err := c.dial(established); err != nil {
			c.cfg.Logger.Errorf("reconnect failed: %v", err)
			backoff = nextBackoff(backoff, c.cfg.MaxReconnectDelay)
			c.markDisconnected()
			continue
		}

		select {
		case err := <-established:
			if err != nil {
				c.cfg.Logger.Errorf("reconnect handshake failed: %v", err)
				backoff = nextBackoff(backoff, c.cfg.MaxReconnectDelay)
				c.markDisconnected()
				continue
			}
		case <-c.closeCh:
			return
		}

		backoff = c.cfg.MinReconnectDelay
		c.resubscribeAll()
	}
}

func nextBackoff(cur, max time.Duration) time.Duration {
	next := cur * 2
	if next > max {
		next = max
	}
	return next
}

// disconnectedSignal returns a channel that receives once when the client
// transitions away from Connected.
func (c *Client) disconnectedSignal() <-chan struct{} {
	ch := make(chan struct{})
	var once sync.Once
	var unregister func(old, new ConnectionState)
	unregister = func(old, new ConnectionState) {
		if new != Connected && new != Connecting && new != Reconnecting {
			once.Do(func() { close(ch) })
		}
	}
	c.mu.Lock()
	c.stateHandlers = append(c.stateHandlers, unregister)
	// If we're already disconnected, fire immediately.
	alreadyDown := c.state != Connected && c.state != Connecting
	c.mu.Unlock()
	if alreadyDown {
		once.Do(func() { close(ch) })
	}
	return ch
}

func (c *Client) markDisconnected() {
	c.setState(Disconnected)
}

// resubscribeAll re-sends pusher:subscribe for every channel the caller
// previously subscribed to, after a reconnect.
func (c *Client) resubscribeAll() {
	c.mu.RLock()
	chans := make([]*Channel, 0, len(c.channels))
	for _, ch := range c.channels {
		chans = append(chans, ch)
	}
	c.mu.RUnlock()

	for _, ch := range chans {
		ch.setState(StateUnsubscribed)
		go func(ch *Channel) {
			if err := c.doSubscribe(context.Background(), ch); err != nil {
				c.cfg.Logger.Errorf("resubscribe to %s failed: %v", ch.Name, err)
			}
		}(ch)
	}
}

// Subscribe subscribes to a channel (public, private-*, or presence-*),
// blocking until the server confirms the subscription or ctx is done. For
// private/presence channels, an AuthURL or Authorizer must be configured
// (see WithAuthURL / WithAppSecret / WithAuthorizer).
func (c *Client) Subscribe(ctx context.Context, name string) (*Channel, error) {
	c.mu.Lock()
	if ch, ok := c.channels[name]; ok {
		c.mu.Unlock()
		if ch.IsSubscribed() {
			return ch, nil
		}
		// Fall through to (re)issue the subscribe request.
		if err := c.doSubscribe(ctx, ch); err != nil {
			return nil, err
		}
		return ch, nil
	}
	ch := newChannel(c, name)
	c.channels[name] = ch
	c.mu.Unlock()

	if err := c.doSubscribe(ctx, ch); err != nil {
		return nil, err
	}
	return ch, nil
}

func (c *Client) doSubscribe(ctx context.Context, ch *Channel) error {
	if requiresAuth(ch.Name) && c.cfg.Authorizer == nil && c.cfg.AuthURL != "" {
		c.cfg.Authorizer = httpAuthorizer(c.cfg)
	}

	var authPayload authResponsePayload
	if requiresAuth(ch.Name) {
		if c.cfg.Authorizer == nil {
			return ErrMissingAuthorizer
		}
		raw, err := c.cfg.Authorizer(c.SocketID(), ch.Name)
		if err != nil {
			return fmt.Errorf("pusher: authorizing channel %q: %w", ch.Name, err)
		}
		if err := json.Unmarshal(raw, &authPayload); err != nil {
			return fmt.Errorf("pusher: parsing auth response for channel %q: %w", ch.Name, err)
		}
	}

	waiter := make(chan error, 1)
	ch.mu.Lock()
	ch.state = StateSubscribing
	ch.subWait = waiter
	ch.mu.Unlock()

	msg := subscribeMessage{
		Event: eventSubscribe,
		Data: subscribeData{
			Channel:     ch.Name,
			Auth:        authPayload.Auth,
			ChannelData: authPayload.ChannelData,
		},
	}
	if err := c.send(msg); err != nil {
		return err
	}

	select {
	case err, ok := <-waiter:
		if ok && err != nil {
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// pendingErr delivers err on a channel's subWait and closes it. Exists so
// channel.go doesn't need to know about the buffered-vs-close semantics.
func (c *Client) pendingErr(waiter chan error, err error) {
	waiter <- err
	close(waiter)
}

// Unsubscribe unsubscribes from and forgets the given channel.
func (c *Client) Unsubscribe(name string) error {
	c.mu.Lock()
	ch, ok := c.channels[name]
	if ok {
		delete(c.channels, name)
	}
	c.mu.Unlock()
	if !ok {
		return nil
	}
	ch.setState(StateUnsubscribed)
	return c.send(unsubscribeMessage{Event: eventUnsubscribe, Data: unsubscribeData{Channel: name}})
}

// Channel returns a previously subscribed channel by name, or nil.
func (c *Client) Channel(name string) *Channel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.channels[name]
}

// send serializes v to JSON and writes it as a single websocket text frame.
func (c *Client) send(v interface{}) error {
	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()
	if conn == nil {
		return ErrNotConnected
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return conn.WriteMessage(websocket.TextMessage, b)
}

// readPump owns the connection's read loop and the associated ping/pong
// activity-timeout watchdog. gen identifies the connection generation this
// pump belongs to; if the client has moved on to a newer connection, the
// pump exits quietly instead of touching shared state.
func (c *Client) readPump(gen int, established chan<- error) {
	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()
	if conn == nil {
		return
	}

	establishedOnce := sync.Once{}
	signalEstablished := func(err error) {
		establishedOnce.Do(func() {
			if established != nil {
				established <- err
			}
		})
	}

	lastActivity := make(chan struct{}, 1)
	watchdogDone := make(chan struct{})
	go c.watchdog(gen, conn, lastActivity, watchdogDone)
	defer close(watchdogDone)

	defer func() {
		c.mu.Lock()
		isCurrent := c.generation == gen
		if isCurrent {
			c.conn = nil
		}
		c.mu.Unlock()
		if isCurrent {
			c.markDisconnected()
		}
	}()

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			c.cfg.Logger.Debugf("read error (gen %d): %v", gen, err)
			signalEstablished(err)
			return
		}

		select {
		case lastActivity <- struct{}{}:
		default:
		}

		var msg rawMessage
		if err := json.Unmarshal(data, &msg); err != nil {
			c.cfg.Logger.Errorf("malformed message: %v", err)
			continue
		}
		payload := decodeData(msg.Data)

		switch msg.Event {
		case eventConnectionEstablished:
			var ced connectionEstablishedData
			if err := json.Unmarshal(payload, &ced); err == nil {
				c.mu.Lock()
				c.socketID = ced.SocketID
				if ced.ActivityTimeout > 0 {
					c.activityTimeout = time.Duration(ced.ActivityTimeout) * time.Second
				}
				c.mu.Unlock()
			}
			c.setState(Connected)
			signalEstablished(nil)
			c.dispatchGlobal("", msg.Event, payload)

		case eventPing:
			_ = c.send(rawMessage{Event: eventPong})

		case eventPong:
			// no-op, activity already recorded above

		case eventError:
			var pe PusherError
			_ = json.Unmarshal(payload, &pe)
			c.cfg.Logger.Errorf("server error: %s", pe.Error())
			c.dispatchGlobal("", msg.Event, payload)
			if pe.IsRefusedConnection() {
				signalEstablished(&pe)
			}

		case eventSubscriptionSucceeded:
			if ch := c.Channel(msg.Channel); ch != nil {
				ch.handleSubscriptionSucceeded(payload)
			}
			c.dispatchGlobal(msg.Channel, msg.Event, payload)

		case eventSubscriptionError:
			if ch := c.Channel(msg.Channel); ch != nil {
				ch.handleSubscriptionError(payload)
			}
			c.dispatchGlobal(msg.Channel, msg.Event, payload)

		case eventMemberAdded:
			if ch := c.Channel(msg.Channel); ch != nil {
				ch.handleMemberAdded(payload)
			}
			c.dispatchGlobal(msg.Channel, msg.Event, payload)

		case eventMemberRemoved:
			if ch := c.Channel(msg.Channel); ch != nil {
				ch.handleMemberRemoved(payload)
			}
			c.dispatchGlobal(msg.Channel, msg.Event, payload)

		default:
			if ch := c.Channel(msg.Channel); ch != nil {
				ch.dispatch(msg.Event, payload)
			}
			c.dispatchGlobal(msg.Channel, msg.Event, payload)
		}
	}
}

func (c *Client) dispatchGlobal(channel, event string, data []byte) {
	c.mu.RLock()
	handlers := append([]GlobalEventHandler(nil), c.globalHandlers...)
	c.mu.RUnlock()
	for _, h := range handlers {
		h(channel, event, data)
	}
}

// watchdog sends pusher:ping after activityTimeout of silence, and forces
// the connection closed if no activity (including a pong) follows within
// PongTimeout, which triggers the read pump's error path and, in turn,
// reconnection.
func (c *Client) watchdog(gen int, conn *websocket.Conn, activity <-chan struct{}, done <-chan struct{}) {
	for {
		c.mu.RLock()
		timeout := c.activityTimeout
		c.mu.RUnlock()
		if timeout <= 0 {
			timeout = 120 * time.Second
		}

		select {
		case <-activity:
			continue
		case <-done:
			return
		case <-time.After(timeout):
		}

		// Idle too long: ping and wait for any activity within PongTimeout.
		if err := c.send(rawMessage{Event: eventPing}); err != nil {
			return
		}
		select {
		case <-activity:
			continue
		case <-done:
			return
		case <-time.After(c.cfg.PongTimeout):
			c.cfg.Logger.Errorf("pong timeout on gen %d, forcing reconnect", gen)
			_ = conn.Close()
			return
		}
	}
}
