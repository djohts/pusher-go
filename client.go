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
	"net"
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
	run      *run  // nil unless connected or trying to be
	link     *link // nil while there is no open connection
	state    ConnectionState
	channels map[string]*Channel

	stateHandlers  []ConnectionStateHandler
	globalHandlers []GlobalEventHandler

	writeMu sync.Mutex // serializes writes to the connection

	activityTimeout time.Duration
}

// run spans everything started by one Connect call, reconnects included.
// It ends when Disconnect is called or the client gives up. Goroutines only
// change shared state while their run is still Client.run.
type run struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// link is a single websocket connection. ctx ends when its read pump exits
// or the run it belongs to ends.
type link struct {
	conn     *websocket.Conn
	ctx      context.Context
	cancel   context.CancelFunc
	socketID string // guarded by Client.mu
}

// NewClient creates a new Client for the given app key. Use options such
// as WithHost, WithCluster, WithAuthURL, WithAppSecret, etc. to configure it.
func NewClient(key string, opts ...Option) *Client {
	cfg := defaultConfig(key, opts...)
	return &Client{
		cfg:             cfg,
		channels:        make(map[string]*Channel),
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
	if c.link == nil {
		return ""
	}
	return c.link.socketID
}

// changeState must be called with c.mu held. The returned func calls the
// state handlers and must be called after c.mu is released.
func (c *Client) changeState(s ConnectionState) (notify func()) {
	old := c.state
	c.state = s
	if old == s {
		return func() {}
	}
	handlers := append([]ConnectionStateHandler(nil), c.stateHandlers...)
	return func() {
		for _, h := range handlers {
			h(old, s)
		}
	}
}

// setState changes the state on behalf of r. It does nothing and returns
// false once r has ended, so that a late goroutine can't undo Disconnect.
func (c *Client) setState(r *run, s ConnectionState) bool {
	c.mu.Lock()
	if c.run != r {
		c.mu.Unlock()
		return false
	}
	notify := c.changeState(s)
	c.mu.Unlock()
	notify()
	return true
}

// Connect dials the websocket server and blocks until the connection is
// established (pusher:connection_established received) or ctx is done. If
// auto-reconnect is enabled (default), the client will keep reconnecting
// in the background after this call returns, until Disconnect is called.
//
// If the attempt fails, Connect returns the error, unless WithConnectRetry
// makes it try again.
//
// If Connect returns an error, no connection is left open and Connect may
// be called again. It returns ErrClosed if Disconnect was called meanwhile,
// and ErrAlreadyConnected if the client is connected, connecting or
// reconnecting.
func (c *Client) Connect(ctx context.Context) error {
	r := &run{}
	r.ctx, r.cancel = context.WithCancel(context.Background())

	c.mu.Lock()
	if c.run != nil {
		c.mu.Unlock()
		r.cancel()
		return ErrAlreadyConnected
	}
	c.run = r
	c.mu.Unlock()

	// End the attempt when either the caller or Disconnect wants it to.
	attemptCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(r.ctx, cancel)()

	l, err := c.open(attemptCtx, r)
	if err != nil && c.cfg.ConnectRetry && attemptCtx.Err() == nil && !isRefused(err) {
		c.cfg.Logger.Errorf("connect failed: %v", err)
		l, err = c.reopen(attemptCtx, r, true)
	}
	if r.ctx.Err() != nil {
		return ErrClosed
	}
	if err != nil {
		c.endRun(r)
		return err
	}

	go c.supervise(r, l)
	return nil
}

// endRun gives up on r, after which Connect can be called again.
func (c *Client) endRun(r *run) {
	r.cancel()
	c.mu.Lock()
	if c.run != r {
		c.mu.Unlock()
		return
	}
	c.run = nil
	notify := c.changeState(Disconnected)
	c.mu.Unlock()
	notify()
}

// open performs a single connection attempt and blocks until
// pusher:connection_established is received. On failure nothing is left
// open, and the caller must move the client out of the Connecting state. If
// ctx ended, the error is ctx.Err().
func (c *Client) open(ctx context.Context, r *run) (*link, error) {
	if !c.setState(r, Connecting) {
		return nil, ErrClosed
	}
	c.cfg.Logger.Infof("dialing %s", c.cfg.wsURL())

	conn, err := c.dial(ctx)
	if err != nil {
		if ctxErr := contextErr(ctx); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("pusher: dial failed: %w", err)
	}

	l := &link{conn: conn}
	l.ctx, l.cancel = context.WithCancel(r.ctx)
	c.mu.Lock()
	if c.run != r {
		c.mu.Unlock()
		l.cancel()
		_ = conn.Close()
		return nil, ErrClosed
	}
	c.link = l
	c.mu.Unlock()

	established := make(chan error, 1)
	go c.readPump(l, established)

	select {
	case err = <-established:
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		c.dropLink(l)
		return nil, err
	}
	return l, nil
}

// dial opens the websocket. DialContext only watches ctx until the TCP
// connection is up, so the wait for the HTTP response is ended by closing
// that connection.
func (c *Client) dial(ctx context.Context) (*websocket.Conn, error) {
	stop := func() bool { return true }
	dialer := websocket.Dialer{
		HandshakeTimeout: c.cfg.DialTimeout,
		NetDialContext: func(dialCtx context.Context, network, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(dialCtx, network, addr)
			if err == nil {
				stop = context.AfterFunc(ctx, func() { _ = conn.Close() })
			}
			return conn, err
		},
	}
	conn, _, err := dialer.DialContext(ctx, c.cfg.wsURL(), nil)
	if !stop() && err == nil {
		_ = conn.Close()
		return nil, ctx.Err()
	}
	return conn, err
}

// contextErr is ctx.Err(), except that it doesn't miss a deadline that has
// passed but whose timer hasn't fired yet. A network deadline derived from
// ctx can be reported slightly before ctx itself ends.
func contextErr(ctx context.Context) error {
	if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return ctx.Err()
}

// dropLink closes l and forgets it if it is the current connection.
func (c *Client) dropLink(l *link) {
	c.mu.Lock()
	if c.link == l {
		c.link = nil
		c.markUnsubscribed()
	}
	c.mu.Unlock()
	l.cancel()
	_ = l.conn.Close()
}

// markUnsubscribed records that no channel is subscribed anymore, so that
// Subscribe sends a new request on the next connection. It must be called
// with c.mu held.
func (c *Client) markUnsubscribed() {
	for _, ch := range c.channels {
		ch.setState(StateUnsubscribed)
	}
}

// Disconnect closes the connection and stops any connection attempt or
// reconnect loop. Safe to call multiple times, and from event and state
// handlers. Connect may be called again afterwards, followed by Subscribe for
// each channel that is still wanted.
func (c *Client) Disconnect() {
	c.mu.Lock()
	r, l := c.run, c.link
	c.run, c.link = nil, nil
	c.markUnsubscribed()
	notify := c.changeState(Closed)
	c.mu.Unlock()

	if r != nil {
		r.cancel()
	}
	if l != nil {
		_ = l.conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
			time.Now().Add(2*time.Second))
		_ = l.conn.Close()
	}
	notify()
}

// supervise waits for the connection to die and then re-dials with
// exponential backoff until r ends. Without auto-reconnect it ends r.
func (c *Client) supervise(r *run, l *link) {
	for {
		<-l.ctx.Done()
		if !*c.cfg.EnableAutoReconnect {
			c.endRun(r)
			return
		}

		var err error
		if l, err = c.reopen(r.ctx, r, false); err != nil {
			return
		}
		c.resubscribeAll(l)
	}
}

// reopen calls open after a backoff delay, and again with a longer one,
// until it succeeds or ctx ends. With stopIfRefused it also returns when
// the server refuses the connection for good.
func (c *Client) reopen(ctx context.Context, r *run, stopIfRefused bool) (*link, error) {
	backoff := c.cfg.MinReconnectDelay
	for {
		if !c.setState(r, Disconnected) || !c.setState(r, Reconnecting) {
			return nil, ErrClosed
		}
		c.cfg.Logger.Infof("reconnecting in %s", backoff)

		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}

		l, err := c.open(ctx, r)
		if err == nil {
			return l, nil
		}
		if ctx.Err() != nil || (stopIfRefused && isRefused(err)) {
			return nil, err
		}
		c.cfg.Logger.Errorf("reconnect failed: %v", err)
		backoff = nextBackoff(backoff, c.cfg.MaxReconnectDelay)
	}
}

func nextBackoff(cur, max time.Duration) time.Duration {
	next := cur * 2
	if next > max {
		next = max
	}
	return next
}

// resubscribeAll re-sends pusher:subscribe for every channel the caller
// previously subscribed to, after a reconnect. The attempts end with l; the
// next connection starts its own.
func (c *Client) resubscribeAll(l *link) {
	c.mu.RLock()
	chans := make([]*Channel, 0, len(c.channels))
	for _, ch := range c.channels {
		chans = append(chans, ch)
	}
	c.mu.RUnlock()

	for _, ch := range chans {
		ch.setState(StateUnsubscribed)
		go func(ch *Channel) {
			if err := c.doSubscribe(l.ctx, l, ch); err != nil {
				c.cfg.Logger.Errorf("resubscribe to %s failed: %v", ch.Name, err)
			}
		}(ch)
	}
}

// Subscribe subscribes to a channel (public, private-*, or presence-*),
// blocking until the server confirms the subscription or ctx is done. For
// private/presence channels, an AuthURL or Authorizer must be configured
// (see WithAuthURL / WithAppSecret / WithAuthorizer).
//
// If the connection is lost meanwhile, Subscribe returns ErrNotConnected.
// The channel is still subscribed to after an automatic reconnect.
func (c *Client) Subscribe(ctx context.Context, name string) (*Channel, error) {
	c.mu.Lock()
	l := c.link
	if ch, ok := c.channels[name]; ok {
		c.mu.Unlock()
		if ch.IsSubscribed() {
			return ch, nil
		}
		// Fall through to (re)issue the subscribe request.
		if err := c.doSubscribe(ctx, l, ch); err != nil {
			return nil, err
		}
		return ch, nil
	}
	ch := newChannel(c, name)
	c.channels[name] = ch
	c.mu.Unlock()

	if err := c.doSubscribe(ctx, l, ch); err != nil {
		return nil, err
	}
	return ch, nil
}

// doSubscribe subscribes to ch on l, which may be nil if there is no
// connection. It never moves on to a later connection, because the auth
// signature is only valid for the socket id of l.
func (c *Client) doSubscribe(ctx context.Context, l *link, ch *Channel) error {
	var authPayload authResponsePayload
	if requiresAuth(ch.Name) {
		if c.cfg.Authorizer == nil && c.cfg.AuthURL == "" {
			return ErrMissingAuthorizer
		}
		if l == nil {
			return ErrNotConnected
		}
		c.mu.RLock()
		socketID := l.socketID
		c.mu.RUnlock()
		raw, err := c.authorize(ctx, l, socketID, ch.Name)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if l.ctx.Err() != nil {
				return ErrNotConnected
			}
			return fmt.Errorf("pusher: authorizing channel %q: %w", ch.Name, err)
		}
		if err := json.Unmarshal(raw, &authPayload); err != nil {
			return fmt.Errorf("pusher: parsing auth response for channel %q: %w", ch.Name, err)
		}
	}

	if l == nil || l.ctx.Err() != nil {
		return ErrNotConnected
	}

	var myID string
	if isPresenceChannel(ch.Name) {
		var member presenceMemberData
		if err := json.Unmarshal([]byte(authPayload.ChannelData), &member); err != nil {
			c.cfg.Logger.Errorf("no user id in channel_data for %s: %v", ch.Name, err)
		}
		myID = string(member.UserID)
	}

	waiter := make(chan error, 1)
	ch.mu.Lock()
	ch.state = StateSubscribing
	ch.subWait = waiter
	ch.myID = myID
	ch.mu.Unlock()

	msg := subscribeMessage{
		Event: eventSubscribe,
		Data: subscribeData{
			Channel:     ch.Name,
			Auth:        authPayload.Auth,
			ChannelData: authPayload.ChannelData,
		},
	}
	if err := c.sendOn(l, msg); err != nil {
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
	case <-l.ctx.Done():
		return ErrNotConnected
	}
}

// authorize gets the auth response for a channel. A request to AuthURL is
// cancelled when ctx or l ends; an Authorizer has to return by itself.
func (c *Client) authorize(ctx context.Context, l *link, socketID, channelName string) ([]byte, error) {
	if c.cfg.Authorizer != nil {
		return c.cfg.Authorizer(socketID, channelName)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(l.ctx, cancel)()
	return httpAuthorizer(ctx, c.cfg)(socketID, channelName)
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

// send writes v to the current connection.
func (c *Client) send(v interface{}) error {
	c.mu.RLock()
	l := c.link
	c.mu.RUnlock()
	if l == nil {
		return ErrNotConnected
	}
	return c.sendOn(l, v)
}

// sendOn serializes v to JSON and writes it to l as a single websocket text
// frame. If the write fails, l can't be used anymore and is closed, which
// makes the read pump exit.
func (c *Client) sendOn(l *link, v interface{}) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	var deadline time.Time
	if c.cfg.WriteTimeout > 0 {
		deadline = time.Now().Add(c.cfg.WriteTimeout)
	}
	_ = l.conn.SetWriteDeadline(deadline)
	if err := l.conn.WriteMessage(websocket.TextMessage, b); err != nil {
		_ = l.conn.Close()
		return fmt.Errorf("pusher: write failed: %w", err)
	}
	return nil
}

// readPump owns the read loop of l and starts the associated ping/pong
// activity-timeout watchdog. It sends nil on established once
// pusher:connection_established is received, or an error if that fails. When
// it exits, l is closed and its ctx ended, which wakes the supervisor.
func (c *Client) readPump(l *link, established chan<- error) {
	defer c.dropLink(l)

	establishedOnce := sync.Once{}
	signalEstablished := func(err error) {
		establishedOnce.Do(func() {
			established <- err
		})
	}

	lastActivity := make(chan struct{}, 1)
	go c.watchdog(l, lastActivity)

	for {
		_, data, err := l.conn.ReadMessage()
		if err != nil {
			c.cfg.Logger.Debugf("read error: %v", err)
			signalEstablished(err)
			return
		}
		if l.ctx.Err() != nil {
			// Messages that were already buffered can still be read after
			// the connection was closed.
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
			err := json.Unmarshal(payload, &ced)
			c.mu.Lock()
			if c.link != l {
				c.mu.Unlock()
				return
			}
			if err == nil {
				l.socketID = ced.SocketID
				if ced.ActivityTimeout > 0 {
					c.activityTimeout = time.Duration(ced.ActivityTimeout) * time.Second
				}
			}
			notify := c.changeState(Connected)
			c.mu.Unlock()
			notify()
			signalEstablished(nil)
			c.dispatchGlobal("", msg.Event, payload)

		case eventPing:
			_ = c.sendOn(l, rawMessage{Event: eventPong})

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
func (c *Client) watchdog(l *link, activity <-chan struct{}) {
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
		case <-l.ctx.Done():
			return
		case <-time.After(timeout):
		}

		// Idle too long: ping and wait for any activity within PongTimeout.
		if err := c.sendOn(l, rawMessage{Event: eventPing}); err != nil {
			return
		}
		select {
		case <-activity:
			continue
		case <-l.ctx.Done():
			return
		case <-time.After(c.cfg.PongTimeout):
			c.cfg.Logger.Errorf("pong timeout, forcing reconnect")
			_ = l.conn.Close()
			return
		}
	}
}
