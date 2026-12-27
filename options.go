package pusher

import (
	"fmt"
	"net/http"
	"time"
)

// Authorizer produces the authentication payload required to subscribe to
// a private or presence channel. socketID is the current connection's
// socket ID and channelName is the channel being subscribed to. It must
// return the raw JSON body that Pusher/Reverb's auth endpoint would have
// returned, e.g. `{"auth":"key:signature","channel_data":"..."}`.
type Authorizer func(socketID, channelName string) (authResponse []byte, err error)

// Config holds all connection options for Client.
type Config struct {
	// Key is the Pusher/Reverb app key. Required.
	Key string

	// Cluster configures the client to talk to Pusher's hosted service on
	// the given cluster, e.g. "mt1", "eu", "ap1". Ignored if Host is set.
	// Defaults to "mt1" if neither Cluster nor Host are set.
	Cluster string

	// Host overrides the websocket host entirely, e.g. "reverb.example.com"
	// or "127.0.0.1". Use this to point the client at a self-hosted Laravel
	// Reverb (or any Pusher-protocol-compatible) server.
	Host string

	// Port overrides the websocket port. Defaults to 443 when UseTLS is
	// true (or unset) and 80 otherwise.
	Port int

	// UseTLS selects wss:// vs ws://. Defaults to true.
	UseTLS *bool

	// AppCluster / ProtocolVersion control the querystring sent on
	// connect. ProtocolVersion defaults to 7.
	ProtocolVersion int

	// AuthURL is an HTTP endpoint the client POSTs
	// {socket_id, channel_name} (form-encoded) to when subscribing to a
	// private/presence channel. The response body is forwarded verbatim
	// as the subscription auth payload. Mutually exclusive with Authorizer
	// (Authorizer takes precedence if both are set).
	AuthURL string

	// AuthHeaders are extra HTTP headers sent with the AuthURL request,
	// e.g. an Authorization bearer token.
	AuthHeaders http.Header

	// AuthTransform lets you customize the *http.Request built for
	// AuthURL before it's sent (e.g. to send JSON instead of form-encoded,
	// or to add query params). Optional.
	AuthTransform func(req *http.Request) error

	// HTTPClient is used for AuthURL requests. Defaults to http.DefaultClient.
	HTTPClient *http.Client

	// Authorizer, if set, is called instead of hitting AuthURL. Useful for
	// signing locally with your app secret, or for custom logic.
	Authorizer Authorizer

	// ActivityTimeout is how long the client waits without any messages
	// (including the server's activity_timeout, once known) before
	// sending a pusher:ping keepalive. Defaults to 120s and is
	// overridden by the value the server sends on pusher:connection_established.
	ActivityTimeout time.Duration

	// PongTimeout is how long the client waits for a pusher:pong (or any
	// message) after sending a ping before it considers the connection
	// dead and reconnects. Defaults to 30s.
	PongTimeout time.Duration

	// EnableAutoReconnect controls whether the client automatically
	// reconnects (with backoff) after an unexpected disconnect. Defaults
	// to true.
	EnableAutoReconnect *bool

	// ConnectRetry makes Connect keep trying, with the same backoff as
	// reconnects, until it succeeds, its context ends or Disconnect is
	// called. Errors that a retry can't fix (Pusher codes 4000-4099) are
	// still returned at once. Defaults to false: Connect returns the error
	// of the first failed attempt.
	ConnectRetry bool

	// MinReconnectDelay / MaxReconnectDelay bound the exponential backoff
	// used between connection attempts. Default 1s / 30s.
	MinReconnectDelay time.Duration
	MaxReconnectDelay time.Duration

	// DialTimeout bounds how long the initial websocket handshake may take.
	// Defaults to 15s.
	DialTimeout time.Duration

	// WriteTimeout bounds how long sending a single message may take. When
	// it passes, the connection is considered dead and the client
	// reconnects. Defaults to 10s; 0 means no limit.
	WriteTimeout time.Duration

	// Logger receives internal debug/info/error log lines. Defaults to a
	// no-op logger. Use NewStdLogger() for logging to stderr.
	Logger Logger
}

// Option mutates a Config. Pass one or more Options to NewClient.
type Option func(*Config)

// WithCluster sets Config.Cluster.
func WithCluster(cluster string) Option { return func(c *Config) { c.Cluster = cluster } }

// WithHost points the client at a custom host (e.g. self-hosted Reverb).
func WithHost(host string, port int) Option {
	return func(c *Config) {
		c.Host = host
		c.Port = port
	}
}

// WithTLS explicitly sets whether to use wss:// (true) or ws:// (false).
func WithTLS(useTLS bool) Option { return func(c *Config) { c.UseTLS = &useTLS } }

// WithAuthURL configures HTTP-endpoint based auth for private/presence channels.
func WithAuthURL(url string, headers http.Header) Option {
	return func(c *Config) {
		c.AuthURL = url
		c.AuthHeaders = headers
	}
}

// WithAuthorizer configures a custom function for producing channel auth payloads.
func WithAuthorizer(fn Authorizer) Option { return func(c *Config) { c.Authorizer = fn } }

// WithAppSecret configures local HMAC-SHA256 auth signing, exactly like the
// Pusher server-side SDKs do. This is the simplest option for private and
// presence channels when your Go process also holds the app secret (very
// common with a self-hosted Reverb server). userData is only used for
// presence channels and may be nil for private channels; it will be
// marshalled to JSON as the `channel_data` field.
func WithAppSecret(secret string, userData func(channelName string) (PresenceUserData, bool)) Option {
	return func(c *Config) {
		c.Authorizer = localSecretAuthorizer(c, secret, userData)
	}
}

// WithActivityTimeout overrides the default 120s activity timeout.
func WithActivityTimeout(d time.Duration) Option { return func(c *Config) { c.ActivityTimeout = d } }

// WithPongTimeout overrides the default 30s pong timeout.
func WithPongTimeout(d time.Duration) Option { return func(c *Config) { c.PongTimeout = d } }

// WithAutoReconnect enables/disables automatic reconnection. Enabled by default.
func WithAutoReconnect(enabled bool) Option {
	return func(c *Config) { c.EnableAutoReconnect = &enabled }
}

// WithConnectRetry sets whether Connect keeps trying when the first
// attempt fails. Disabled by default.
func WithConnectRetry(enabled bool) Option { return func(c *Config) { c.ConnectRetry = enabled } }

// WithReconnectBackoff overrides the min/max exponential backoff delays.
func WithReconnectBackoff(min, max time.Duration) Option {
	return func(c *Config) {
		c.MinReconnectDelay = min
		c.MaxReconnectDelay = max
	}
}

// WithDialTimeout overrides the default 15s dial timeout.
func WithDialTimeout(d time.Duration) Option { return func(c *Config) { c.DialTimeout = d } }

// WithWriteTimeout overrides the default 10s write timeout.
func WithWriteTimeout(d time.Duration) Option { return func(c *Config) { c.WriteTimeout = d } }

// WithLogger sets a custom Logger implementation.
func WithLogger(l Logger) Option { return func(c *Config) { c.Logger = l } }

// WithHTTPClient overrides the *http.Client used for AuthURL requests.
func WithHTTPClient(hc *http.Client) Option { return func(c *Config) { c.HTTPClient = hc } }

func defaultConfig(key string, opts ...Option) *Config {
	c := &Config{
		Key:               key,
		Cluster:           "mt1",
		ProtocolVersion:   7,
		ActivityTimeout:   120 * time.Second,
		PongTimeout:       30 * time.Second,
		MinReconnectDelay: 1 * time.Second,
		MaxReconnectDelay: 30 * time.Second,
		DialTimeout:       15 * time.Second,
		WriteTimeout:      10 * time.Second,
		HTTPClient:        http.DefaultClient,
		Logger:            nopLogger{},
	}
	for _, o := range opts {
		o(c)
	}
	if c.UseTLS == nil {
		t := true
		c.UseTLS = &t
	}
	if c.EnableAutoReconnect == nil {
		t := true
		c.EnableAutoReconnect = &t
	}
	if c.Port == 0 {
		if *c.UseTLS {
			c.Port = 443
		} else {
			c.Port = 80
		}
	}
	return c
}

func (c *Config) wsURL() string {
	scheme := "ws"
	if *c.UseTLS {
		scheme = "wss"
	}
	host := c.Host
	if host == "" {
		host = fmt.Sprintf("ws-%s.pusher.com", c.Cluster)
	}
	return fmt.Sprintf("%s://%s:%d/app/%s?protocol=%d&client=pusher-go&version=1.0.0",
		scheme, host, c.Port, c.Key, c.ProtocolVersion)
}
