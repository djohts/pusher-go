package pusher

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const establishedMsg = `{"event":"pusher:connection_established","data":"{\"socket_id\":\"1.1\"}"}`

// testServer runs handle for every incoming request, with n counting from
// 1, and keeps track of how many are in progress.
type testServer struct {
	*httptest.Server
	dials atomic.Int32
	open  atomic.Int32
}

func newTestServer(t *testing.T, handle func(n int, w http.ResponseWriter, r *http.Request)) *testServer {
	t.Helper()
	s := &testServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(s.dials.Add(1))
		s.open.Add(1)
		defer s.open.Add(-1)
		handle(n, w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func testClient(t *testing.T, addr string, opts ...Option) *Client {
	t.Helper()
	host, p, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	port, _ := strconv.Atoi(p)
	c := NewClient("key", append([]Option{
		WithHost(host, port),
		WithTLS(false),
		WithReconnectBackoff(20*time.Millisecond, 50*time.Millisecond),
	}, opts...)...)
	t.Cleanup(c.Disconnect)
	return c
}

func (s *testServer) client(t *testing.T, opts ...Option) *Client {
	t.Helper()
	return testClient(t, s.Listener.Addr().String(), opts...)
}

func upgrade(w http.ResponseWriter, r *http.Request) *websocket.Conn {
	up := websocket.Upgrader{}
	conn, err := up.Upgrade(w, r, nil)
	if err != nil {
		panic(http.ErrAbortHandler)
	}
	return conn
}

func write(conn *websocket.Conn, msg string) {
	_ = conn.WriteMessage(websocket.TextMessage, []byte(msg))
}

// serve confirms subscriptions until the connection ends.
func serve(conn *websocket.Conn) {
	defer conn.Close()
	for {
		msg, err := readMessage(conn)
		if err != nil {
			return
		}
		if msg.Event == eventSubscribe {
			confirm(conn, msg)
		}
	}
}

func readMessage(conn *websocket.Conn) (msg rawMessage, err error) {
	err = conn.ReadJSON(&msg)
	return msg, err
}

func confirm(conn *websocket.Conn, subscribe rawMessage) {
	var data subscribeData
	_ = json.Unmarshal(subscribe.Data, &data)
	_ = conn.WriteJSON(rawMessage{Event: eventSubscriptionSucceeded, Channel: data.Channel, Data: json.RawMessage(`"{}"`)})
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func receive[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func connect(t *testing.T, c *Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
}

func subscribe(t *testing.T, c *Client, name string) *Channel {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ch, err := c.Subscribe(ctx, name)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	return ch
}

// clientGoroutines counts the goroutines that are running fn, a method of
// Client, or any method of Client if fn is "".
func clientGoroutines(fn string) int {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	n := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "pusher-go.(*Client)."+fn) {
			n++
		}
	}
	return n
}

func TestDisconnectDuringReconnect(t *testing.T) {
	for _, stage := range []string{"backoff", "dial", "handshake"} {
		t.Run(stage, func(t *testing.T) {
			drop := make(chan struct{})
			reconnecting := make(chan struct{}, 10)
			release := make(chan struct{})
			gone := make(chan struct{}, 10)
			var resubscribed atomic.Bool
			s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
				if n == 1 {
					conn := upgrade(w, r)
					write(conn, establishedMsg)
					msg, _ := readMessage(conn)
					confirm(conn, msg)
					<-drop
					conn.Close()
					return
				}
				if stage == "dial" {
					reconnecting <- struct{}{}
					select {
					case <-r.Context().Done():
						gone <- struct{}{}
						return
					case <-release:
					}
				}
				conn := upgrade(w, r)
				defer conn.Close()
				if stage == "handshake" {
					reconnecting <- struct{}{}
					<-release
				}
				write(conn, establishedMsg)
				if _, err := readMessage(conn); err == nil {
					resubscribed.Store(true)
					_, _ = readMessage(conn)
				}
			})
			var opts []Option
			if stage == "backoff" {
				opts = append(opts, WithReconnectBackoff(200*time.Millisecond, time.Second))
			}
			c := s.client(t, opts...)
			connect(t, c)
			subscribe(t, c, "my-channel")

			close(drop)
			if stage == "backoff" {
				eventually(t, "the client is reconnecting", func() bool { return c.State() == Reconnecting })
			} else {
				receive(t, "the reconnect", reconnecting)
			}
			c.Disconnect()
			if stage == "dial" {
				select {
				case <-gone:
				case <-time.After(time.Second):
					t.Error("the dial was not cancelled")
				}
			}
			dials := s.dials.Load()
			close(release)

			for end := time.Now().Add(400 * time.Millisecond); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
				if got := c.State(); got != Closed {
					t.Fatalf("state = %s after Disconnect, want closed", got)
				}
			}
			if got := s.dials.Load(); got != dials {
				t.Errorf("client dialed again after Disconnect")
			}
			if resubscribed.Load() {
				t.Error("client resubscribed after Disconnect")
			}
			if got := s.open.Load(); got != 0 {
				t.Errorf("%d connections still open after Disconnect", got)
			}
			if got := clientGoroutines(""); got != 0 {
				t.Errorf("%d goroutines still running after Disconnect", got)
			}
		})
	}
}

func TestDisconnectFromStateHandler(t *testing.T) {
	s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		conn := upgrade(w, r)
		write(conn, establishedMsg)
		if n == 1 {
			conn.Close()
			return
		}
		serve(conn)
	})
	c := s.client(t)
	c.OnStateChange(func(old, new ConnectionState) {
		if old == Reconnecting {
			c.Disconnect()
		}
	})
	connect(t, c)
	eventually(t, "the client is closed", func() bool { return c.State() == Closed })
	eventually(t, "all goroutines have ended", func() bool { return clientGoroutines("") == 0 })
	if got := c.State(); got != Closed {
		t.Errorf("state = %s, want closed", got)
	}
}

// stallingServer never finishes the first connection attempt.
func stallingServer(t *testing.T, stage string) (s *testServer, started chan struct{}) {
	started = make(chan struct{}, 1)
	s = newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		if n > 1 {
			conn := upgrade(w, r)
			write(conn, establishedMsg)
			serve(conn)
			return
		}
		if stage == "dial" {
			started <- struct{}{}
			<-r.Context().Done()
			return
		}
		conn := upgrade(w, r)
		started <- struct{}{}
		serve(conn)
	})
	return s, started
}

func TestConnectContextEnds(t *testing.T) {
	for _, stage := range []string{"dial", "handshake"} {
		for _, want := range []error{context.Canceled, context.DeadlineExceeded} {
			t.Run(stage+"/"+want.Error(), func(t *testing.T) {
				s, started := stallingServer(t, stage)
				c := s.client(t)
				ctx, cancel := context.WithCancel(context.Background())
				if want == context.DeadlineExceeded {
					ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
				}
				defer cancel()

				result := make(chan error, 1)
				go func() { result <- c.Connect(ctx) }()
				receive(t, "the connection attempt", started)
				if want == context.Canceled {
					cancel()
				}
				if err := receive(t, "Connect to return", result); err != want {
					t.Errorf("Connect = %v, want %v", err, want)
				}
				if got := c.State(); got != Disconnected {
					t.Errorf("state = %s, want disconnected", got)
				}
				eventually(t, "the connection is closed", func() bool { return s.open.Load() == 0 })
				eventually(t, "all goroutines have ended", func() bool { return clientGoroutines("") == 0 })

				connect(t, c)
				if got := c.State(); got != Connected {
					t.Errorf("state = %s after the second Connect, want connected", got)
				}
			})
		}
	}
}

func TestDisconnectDuringConnect(t *testing.T) {
	for _, stage := range []string{"dial", "handshake"} {
		t.Run(stage, func(t *testing.T) {
			s, started := stallingServer(t, stage)
			c := s.client(t)
			result := make(chan error, 1)
			go func() { result <- c.Connect(context.Background()) }()
			receive(t, "the connection attempt", started)
			c.Disconnect()
			if err := receive(t, "Connect to return", result); !errors.Is(err, ErrClosed) {
				t.Errorf("Connect = %v, want ErrClosed", err)
			}
			if got := c.State(); got != Closed {
				t.Errorf("state = %s, want closed", got)
			}
			eventually(t, "the connection is closed", func() bool { return s.open.Load() == 0 })
		})
	}
}

func TestReconnectAfterDisconnectAndConnect(t *testing.T) {
	s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		conn := upgrade(w, r)
		write(conn, establishedMsg)
		if n == 2 {
			conn.Close()
			return
		}
		serve(conn)
	})
	c := s.client(t)
	connect(t, c)
	c.Disconnect()
	connect(t, c)
	eventually(t, "the client has reconnected", func() bool { return s.dials.Load() == 3 && c.State() == Connected })
}

func TestSubscribeAfterManualConnect(t *testing.T) {
	for name, autoReconnect := range map[string]bool{"disconnect": true, "connection lost": false} {
		t.Run(name, func(t *testing.T) {
			drop := make(chan struct{})
			subscribed := make(chan int, 10)
			s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
				conn := upgrade(w, r)
				defer conn.Close()
				write(conn, establishedMsg)
				msg, err := readMessage(conn)
				if err != nil {
					return
				}
				subscribed <- n
				confirm(conn, msg)
				if n == 1 {
					<-drop
					return
				}
				serve(conn)
			})
			c := s.client(t, WithAutoReconnect(autoReconnect))
			connect(t, c)
			ch := subscribe(t, c, "my-channel")
			receive(t, "the first subscribe", subscribed)

			if autoReconnect {
				c.Disconnect()
				close(drop)
			} else {
				close(drop)
				eventually(t, "the client is disconnected", func() bool { return c.State() == Disconnected })
			}
			if got := ch.State(); got != StateUnsubscribed {
				t.Errorf("channel state = %s without a connection, want unsubscribed", got)
			}

			connect(t, c)
			subscribe(t, c, "my-channel")
			if got := receive(t, "the second subscribe", subscribed); got != 2 {
				t.Errorf("subscribed on connection %d, want 2", got)
			}
		})
	}
}

func TestConnectionLostWhileSubscribing(t *testing.T) {
	s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		conn := upgrade(w, r)
		write(conn, establishedMsg)
		if n <= 3 {
			// Drop the connection instead of confirming the subscription.
			_, _ = readMessage(conn)
			conn.Close()
			return
		}
		serve(conn)
	})
	c := s.client(t)
	connect(t, c)

	result := make(chan error, 1)
	go func() {
		_, err := c.Subscribe(context.Background(), "my-channel")
		result <- err
	}()
	if err := receive(t, "Subscribe to return", result); !errors.Is(err, ErrNotConnected) {
		t.Errorf("Subscribe = %v, want ErrNotConnected", err)
	}
	eventually(t, "the channel is resubscribed", c.Channel("my-channel").IsSubscribed)
	eventually(t, "no resubscribe is waiting", func() bool { return clientGoroutines("doSubscribe") == 0 })
}

func TestReconnectAddsNoStateHandlers(t *testing.T) {
	s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		conn := upgrade(w, r)
		write(conn, establishedMsg)
		if n <= 3 {
			conn.Close()
			return
		}
		serve(conn)
	})
	c := s.client(t)
	connect(t, c)
	eventually(t, "the client has reconnected", func() bool { return s.dials.Load() == 4 && c.State() == Connected })
	c.mu.RLock()
	defer c.mu.RUnlock()
	if got := len(c.stateHandlers); got != 0 {
		t.Errorf("%d state handlers registered by reconnects", got)
	}
}

func TestStalledWriteReconnects(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		conn := upgrade(w, r)
		write(conn, establishedMsg)
		if n == 1 {
			msg, _ := readMessage(conn)
			confirm(conn, msg)
			<-done // stop reading, but keep the connection open
			conn.Close()
			return
		}
		serve(conn)
	})
	c := s.client(t,
		WithWriteTimeout(200*time.Millisecond),
		WithAuthorizer(func(socketID, channelName string) ([]byte, error) { return []byte(`{"auth":"x"}`), nil }),
	)
	connect(t, c)
	ch := subscribe(t, c, "private-chat")

	result := make(chan error, 1)
	go func() {
		data := strings.Repeat("x", 1<<20)
		for {
			if err := ch.Trigger("client-event", data); err != nil {
				result <- err
				return
			}
		}
	}()
	receive(t, "the stalled Trigger to fail", result)
	eventually(t, "the client has reconnected", func() bool { return s.dials.Load() == 2 && c.State() == Connected })
	eventually(t, "the channel is resubscribed", ch.IsSubscribed)
	if err := ch.Trigger("client-event", "x"); err != nil {
		t.Errorf("Trigger after the reconnect: %v", err)
	}
}

func TestConnectAgainAfterFailure(t *testing.T) {
	const refused = `{"event":"pusher:error","data":"{\"code\":4001,\"message\":\"no such app\"}"}`
	s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		if n == 1 {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		conn := upgrade(w, r)
		if n == 2 {
			write(conn, refused)
		} else {
			write(conn, establishedMsg)
		}
		serve(conn)
	})
	c := s.client(t)
	if err := c.Connect(context.Background()); !errors.Is(err, websocket.ErrBadHandshake) {
		t.Errorf("first Connect = %v, want ErrBadHandshake", err)
	}
	var pe *PusherError
	if err := c.Connect(context.Background()); !errors.As(err, &pe) || pe.Code != 4001 {
		t.Errorf("second Connect = %v, want error 4001", err)
	}
	if got := c.State(); got != Disconnected {
		t.Errorf("state = %s, want disconnected", got)
	}
	eventually(t, "the refused connection is closed", func() bool { return s.open.Load() == 0 })
	time.Sleep(100 * time.Millisecond)
	if got := s.dials.Load(); got != 2 {
		t.Errorf("%d dials, want no retries by default", got)
	}
	connect(t, c)
	if err := c.Connect(context.Background()); !errors.Is(err, ErrAlreadyConnected) {
		t.Errorf("Connect while connected = %v, want ErrAlreadyConnected", err)
	}
}

func TestConnectRetry(t *testing.T) {
	s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		switch n {
		case 1:
			http.Error(w, "starting", http.StatusServiceUnavailable)
		case 2:
			upgrade(w, r).Close()
		default:
			conn := upgrade(w, r)
			write(conn, establishedMsg)
			if n == 3 {
				_, _ = readMessage(conn)
				conn.Close()
				return
			}
			serve(conn)
		}
	})
	c := s.client(t, WithConnectRetry(true))
	connect(t, c)
	if got := s.dials.Load(); got != 3 {
		t.Errorf("connected after %d dials, want 3", got)
	}
	_ = c.send(rawMessage{Event: eventPing}) // makes the server drop the connection
	eventually(t, "the client has reconnected", func() bool { return s.dials.Load() == 4 && c.State() == Connected })
}

func TestConnectRetryStops(t *testing.T) {
	unavailable := func(n int, w http.ResponseWriter, r *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}
	check := func(t *testing.T, s *testServer, c *Client, want ConnectionState) {
		t.Helper()
		if got := c.State(); got != want {
			t.Errorf("state = %s, want %s", got, want)
		}
		dials := s.dials.Load()
		time.Sleep(100 * time.Millisecond)
		if got := s.dials.Load(); got != dials {
			t.Error("client dialed again after Connect returned")
		}
		eventually(t, "all goroutines have ended", func() bool { return clientGoroutines("") == 0 })
	}

	t.Run("context", func(t *testing.T) {
		s := newTestServer(t, unavailable)
		c := s.client(t, WithConnectRetry(true))
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		if err := c.Connect(ctx); err != context.DeadlineExceeded {
			t.Errorf("Connect = %v, want context.DeadlineExceeded", err)
		}
		if got := s.dials.Load(); got < 2 {
			t.Errorf("%d dials, want retries", got)
		}
		check(t, s, c, Disconnected)
	})

	t.Run("disconnect", func(t *testing.T) {
		s := newTestServer(t, unavailable)
		c := s.client(t, WithConnectRetry(true))
		result := make(chan error, 1)
		go func() { result <- c.Connect(context.Background()) }()
		eventually(t, "Connect is retrying", func() bool { return s.dials.Load() >= 2 })
		c.Disconnect()
		if err := receive(t, "Connect to return", result); !errors.Is(err, ErrClosed) {
			t.Errorf("Connect = %v, want ErrClosed", err)
		}
		check(t, s, c, Closed)
	})

	for name, refuse := range map[string]func(conn *websocket.Conn){
		"refused by event": func(conn *websocket.Conn) {
			write(conn, `{"event":"pusher:error","data":{"code":4001,"message":"no such app"}}`)
			serve(conn)
		},
		"refused by close code": func(conn *websocket.Conn) {
			_ = conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(4001, "no such app"))
			serve(conn)
		},
	} {
		t.Run(name, func(t *testing.T) {
			// The first attempt fails in a way that is retried.
			s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
				if n == 1 {
					unavailable(n, w, r)
					return
				}
				refuse(upgrade(w, r))
			})
			c := s.client(t, WithConnectRetry(true))
			result := make(chan error, 1)
			go func() { result <- c.Connect(context.Background()) }()
			if err := receive(t, "Connect to return", result); !isRefused(err) {
				t.Errorf("Connect = %v, want error 4001", err)
			}
			if got := s.dials.Load(); got != 2 {
				t.Errorf("%d dials, want 2", got)
			}
			check(t, s, c, Disconnected)
		})
	}
}

func TestPresenceUserID(t *testing.T) {
	// The ids as JSON: those of the first and second connection, and that of
	// another member.
	for name, ids := range map[string][3]string{
		"string": {`"user-1"`, `"user-2"`, `"user-3"`},
		"number": {`41`, `12345678901234567890`, `43`},
	} {
		t.Run(name, func(t *testing.T) {
			plain := func(i int) string { return strings.Trim(ids[i], `"`) }
			drop := make(chan struct{})
			s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
				conn := upgrade(w, r)
				write(conn, establishedMsg)
				_, _ = readMessage(conn)
				write(conn, `{"event":"pusher_internal:subscription_succeeded","channel":"presence-room","data":{"presence":{"count":1,"ids":[`+
					ids[n-1]+`],"hash":{"`+plain(n-1)+`":{"name":"Ada"}}}}}`)
				write(conn, `{"event":"pusher_internal:member_added","channel":"presence-room","data":{"user_id":`+ids[2]+`}}`)
				if n == 1 {
					<-drop
					conn.Close()
					return
				}
				serve(conn)
			})
			var auths atomic.Int32
			c := s.client(t, WithAuthorizer(func(socketID, channelName string) ([]byte, error) {
				data := `{"user_id":` + ids[auths.Add(1)-1] + `,"user_info":{"name":"Ada"}}`
				return json.Marshal(authResponsePayload{Auth: "x", ChannelData: data})
			}))
			hasMembers := func(ch *Channel, own string) bool {
				members := ch.Members()
				return len(members) == 2 && members[own] != nil && hasKey(members, plain(2))
			}

			connect(t, c)
			ch := subscribe(t, c, "presence-room")
			if got := ch.MyID(); got != plain(0) {
				t.Errorf("MyID = %q, want %q", got, plain(0))
			}
			eventually(t, "the members are known", func() bool { return hasMembers(ch, plain(0)) })

			close(drop)
			eventually(t, "the members are known after the reconnect", func() bool { return hasMembers(ch, plain(1)) })
			if got := ch.MyID(); got != plain(1) {
				t.Errorf("MyID after the reconnect = %q, want %q", got, plain(1))
			}
		})
	}
}

func hasKey(m map[string]json.RawMessage, key string) bool {
	_, ok := m[key]
	return ok
}

func TestAuthURL(t *testing.T) {
	var hang atomic.Bool
	hanging := make(chan struct{}, 100)
	auth := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) // lets the server notice a cancelled request
		if hang.Load() {
			hanging <- struct{}{}
			<-r.Context().Done()
			return
		}
		_, _ = w.Write([]byte(`{"auth":"x"}`))
	})
	drop := make(chan struct{})
	s := newTestServer(t, func(n int, w http.ResponseWriter, r *http.Request) {
		conn := upgrade(w, r)
		write(conn, establishedMsg)
		if n == 1 {
			go func() {
				<-drop
				conn.Close()
			}()
		}
		serve(conn)
	})
	c := s.client(t, WithAuthURL(auth.URL, nil), WithHTTPClient(auth.Client()))
	connect(t, c)

	// Concurrent subscribes, for the race detector.
	var names []string
	for i := 0; i < 20; i++ {
		names = append(names, "private-"+strconv.Itoa(i))
	}
	results := make(chan error, len(names))
	start := make(chan struct{})
	for _, name := range names {
		go func(name string) {
			<-start
			_, err := c.Subscribe(context.Background(), name)
			results <- err
		}(name)
	}
	close(start)
	for range names {
		if err := receive(t, "Subscribe to return", results); err != nil {
			t.Errorf("Subscribe: %v", err)
		}
	}

	// Disconnect cancels the auth requests of a resubscribe.
	hang.Store(true)
	close(drop)
	for range names {
		receive(t, "an auth request", hanging)
	}
	c.Disconnect()
	eventually(t, "the auth requests are cancelled", func() bool { return auth.open.Load() == 0 })
	eventually(t, "all goroutines have ended", func() bool { return clientGoroutines("") == 0 })
}
