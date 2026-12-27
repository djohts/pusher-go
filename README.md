# pusher-go

A fully-featured Go client for the [Pusher Channels](https://pusher.com/docs/channels/) websocket
protocol — compatible with Pusher's hosted service **and** self-hosted
[Laravel Reverb](https://reverb.laravel.com/) (or anything else speaking the same protocol).

```
go get github.com/djohts/pusher-go
```

## Features

- Public, private (`private-*`), and presence (`presence-*`) channels
- Presence member tracking (`Members()`, `OnMemberAdded`, `OnMemberRemoved`)
- Client events (`client-*`) on private/presence channels
- Two ways to authenticate private/presence subscriptions:
  - `WithAuthURL` — hit your existing HTTP auth endpoint, exactly like the JS client
  - `WithAppSecret` — sign locally with your app secret (handy when your Go
    process also holds the Reverb/Pusher secret), or `WithAuthorizer` for
    fully custom logic
- Automatic reconnection with exponential backoff, and automatic
  re-subscription to all channels after a reconnect
- Optional retrying of the first connection (`WithConnectRetry`)
- Protocol-level ping/pong keepalive honoring the server's `activity_timeout`
- Write timeouts, so that a stalled network leads to a reconnect instead of
  blocking the caller
- Works against Pusher's hosted clusters (`WithCluster`) or any custom host
  (`WithHost`) — e.g. a local Reverb instance
- Global event binding (`Client.BindGlobal`) in addition to per-channel `Bind`
- Connection state change notifications (`Client.OnStateChange`)
- Zero required external logging/config dependencies; only dependency is
  `gorilla/websocket`

## Quick start

```go
package main

import (
	"context"
	"log"

	pusher "github.com/djohts/pusher-go"
)

func main() {
	client := pusher.NewClient("app-key",
		pusher.WithHost("localhost", 8080), // point at your Reverb server
		pusher.WithTLS(false),
	)

	ctx := context.Background()
	if err := client.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Disconnect()

	ch, err := client.Subscribe(ctx, "orders")
	if err != nil {
		log.Fatal(err)
	}

	ch.Bind("order.created", func(data []byte) {
		log.Printf("order.created: %s", data)
	})

	select {} // block forever
}
```

Connecting to Pusher's hosted service instead of a self-hosted server is just
a matter of picking a cluster:

```go
client := pusher.NewClient("app-key", pusher.WithCluster("eu"))
```

## Private & presence channels

Two supported approaches:

**1. HTTP auth endpoint** (mirrors the official JS client):

```go
client := pusher.NewClient("app-key",
	pusher.WithHost("localhost", 8080),
	pusher.WithTLS(false),
	pusher.WithAuthURL("https://myapp.test/broadcasting/auth", http.Header{
		"Authorization": {"Bearer " + token},
	}),
)

ch, err := client.Subscribe(ctx, "private-orders.42")
```

**2. Local signing with the app secret** (no HTTP round-trip; great for
backend-to-backend use where your process already has the secret):

```go
client := pusher.NewClient("app-key",
	pusher.WithHost("localhost", 8080),
	pusher.WithTLS(false),
	pusher.WithAppSecret("app-secret", func(channel string) (pusher.PresenceUserData, bool) {
		return pusher.PresenceUserData{
			UserID:   "user-42",
			UserInfo: map[string]string{"name": "Ada Lovelace"},
		}, true
	}),
)

ch, err := client.Subscribe(ctx, "presence-room")
ch.OnMemberAdded(func(m pusher.PresenceMember) {
	log.Printf("joined: %s", m.UserID)
})
```

`WithAppSecret`'s callback is only invoked (and only required) for
`presence-*` channels; it's ignored for `private-*` channels.

## Client events

```go
err := ch.Trigger("client-typing", map[string]bool{"typing": true})
```

Client events must be prefixed `client-`, are only valid on private/presence
channels, and require the server to have client events enabled for that
channel.

## Reconnection

Enabled by default. On disconnect, the client backs off exponentially
(configurable via `WithReconnectBackoff`) and automatically re-subscribes to
every channel that was previously subscribed once the new connection is
established. Disable with `pusher.WithAutoReconnect(false)`.

The first `Connect` is not retried by default: it returns the error, and you can
call it again. With `pusher.WithConnectRetry(true)` it keeps trying with the same
backoff until it succeeds, its context ends or `Disconnect` is called. Errors that
a retry can't fix, such as an unknown app key (Pusher codes 4000-4099), are still
returned at once.

```go
client.OnStateChange(func(old, new pusher.ConnectionState) {
	log.Printf("%s -> %s", old, new)
})
```

## Configuration reference

| Option | Purpose |
|---|---|
| `WithCluster(cluster)` | Use Pusher's hosted service on a given cluster |
| `WithHost(host, port)` | Point at a custom server (e.g. self-hosted Reverb) |
| `WithTLS(bool)` | `wss://` vs `ws://` |
| `WithAuthURL(url, headers)` | HTTP auth endpoint for private/presence channels |
| `WithAuthorizer(fn)` | Fully custom auth logic |
| `WithAppSecret(secret, userDataFn)` | Local HMAC signing, no HTTP round trip |
| `WithActivityTimeout(d)` / `WithPongTimeout(d)` | Keepalive tuning |
| `WithAutoReconnect(bool)` / `WithReconnectBackoff(min, max)` | Reconnection behavior |
| `WithConnectRetry(bool)` | Make `Connect` keep trying if the first attempt fails (default off) |
| `WithDialTimeout(d)` | Handshake timeout |
| `WithWriteTimeout(d)` | Time limit for sending a message, after which the client reconnects (default 10s) |
| `WithLogger(logger)` | Plug in your own logging (see `pusher.NewStdLogger`) |
| `WithHTTPClient(hc)` | Custom HTTP client for `WithAuthURL` requests |

See [examples/](./examples) for complete runnable programs.

## License

MIT
