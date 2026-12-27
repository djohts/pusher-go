package pusher

import (
	"errors"
	"fmt"

	"github.com/gorilla/websocket"
)

// Sentinel errors.
var (
	ErrNotConnected      = errors.New("pusher: client is not connected")
	ErrAlreadyConnected  = errors.New("pusher: client is already connected")
	ErrSubscribeTimeout  = errors.New("pusher: subscription timed out")
	ErrConnectTimeout    = errors.New("pusher: connection timed out")
	ErrMissingAuthorizer = errors.New("pusher: private/presence channel requires an AuthURL or Authorizer to be configured")
	ErrClosed            = errors.New("pusher: client was closed")
)

// PusherError represents an error event ("pusher:error") sent by the
// server over the websocket connection.
type PusherError struct {
	Message string `json:"message"`
	Code    int    `json:"code"`
}

func (e *PusherError) Error() string {
	if e.Code != 0 {
		return fmt.Sprintf("pusher: server error %d: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("pusher: server error: %s", e.Message)
}

// IsRefusedConnection reports whether the given error code indicates the
// server refused the connection outright (4000-4099 per the Pusher protocol).
func (e *PusherError) IsRefusedConnection() bool {
	return e.Code >= 4000 && e.Code <= 4099
}

// isRefused reports whether err means that the server refused the
// connection outright, either with a pusher:error event or only with the
// close code of the websocket.
func isRefused(err error) bool {
	var pe *PusherError
	if errors.As(err, &pe) {
		return pe.IsRefusedConnection()
	}
	var ce *websocket.CloseError
	return errors.As(err, &ce) && ce.Code >= 4000 && ce.Code <= 4099
}

// IsRetryable reports whether reconnecting could reasonably resolve the
// error (4100-4199 = try again later, 4200-4299 = connection closed by the
// server but reconnect is fine).
func (e *PusherError) IsRetryable() bool {
	return (e.Code >= 4100 && e.Code <= 4199) || (e.Code >= 4200 && e.Code <= 4299)
}
