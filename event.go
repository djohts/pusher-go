package pusher

import (
	"bytes"
	"encoding/json"
)

// Protocol-level event names.
const (
	eventConnectionEstablished = "pusher:connection_established"
	eventPing                  = "pusher:ping"
	eventPong                  = "pusher:pong"
	eventError                 = "pusher:error"
	eventSubscribe             = "pusher:subscribe"
	eventUnsubscribe           = "pusher:unsubscribe"
	eventSubscriptionSucceeded = "pusher_internal:subscription_succeeded"
	eventSubscriptionError     = "pusher_internal:subscription_error"
	eventMemberAdded           = "pusher_internal:member_added"
	eventMemberRemoved         = "pusher_internal:member_removed"

	// ClientEventPrefix must prefix any event name triggered by clients on
	// private/presence channels (enforced by the server).
	ClientEventPrefix = "client-"
)

// rawMessage mirrors the wire format used by Pusher/Reverb:
//
//	{"event": "...", "data": "...", "channel": "..."}
//
// `data` is usually itself JSON-encoded as a string, but some server
// messages (older protocol versions / some servers) send it as a raw
// object. rawMessage.Data therefore captures the raw bytes and decodeData
// normalizes both forms.
type rawMessage struct {
	Event   string          `json:"event"`
	Data    json.RawMessage `json:"data,omitempty"`
	Channel string          `json:"channel,omitempty"`
}

// decodeData normalizes the `data` field of a message into raw JSON bytes
// representing the payload, regardless of whether the server double-encoded
// it as a JSON string or sent it as a plain object.
func decodeData(raw json.RawMessage) []byte {
	if len(raw) == 0 {
		return raw
	}
	// If it's a JSON string ("...\"..."), unquote one level.
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			return []byte(s)
		}
	}
	return raw
}

type connectionEstablishedData struct {
	SocketID        string `json:"socket_id"`
	ActivityTimeout int    `json:"activity_timeout"`
}

type subscribeMessage struct {
	Event string        `json:"event"`
	Data  subscribeData `json:"data"`
}

type subscribeData struct {
	Channel     string `json:"channel"`
	Auth        string `json:"auth,omitempty"`
	ChannelData string `json:"channel_data,omitempty"`
}

type unsubscribeMessage struct {
	Event string          `json:"event"`
	Data  unsubscribeData `json:"data"`
}

type unsubscribeData struct {
	Channel string `json:"channel"`
}

type clientEventMessage struct {
	Event   string      `json:"event"`
	Data    interface{} `json:"data"`
	Channel string      `json:"channel"`
}

// PresenceUserData is the `channel_data` payload for presence channel
// subscriptions, matching what the Pusher HTTP auth endpoints normally
// return: a unique user id and arbitrary user info.
type PresenceUserData struct {
	UserID   string      `json:"user_id"`
	UserInfo interface{} `json:"user_info,omitempty"`
}

// PresenceMember describes one member of a presence channel.
type PresenceMember struct {
	UserID   string          `json:"user_id"`
	UserInfo json.RawMessage `json:"user_info,omitempty"`
}

// userID is a presence user id. The protocol uses strings, but some servers
// send numbers, which are kept exactly as written.
type userID string

func (id *userID) UnmarshalJSON(b []byte) error {
	if bytes.Equal(b, []byte("null")) {
		return nil
	}
	if b[0] == '"' {
		return json.Unmarshal(b, (*string)(id))
	}
	var n json.Number
	if err := json.Unmarshal(b, &n); err != nil {
		return err
	}
	*id = userID(n)
	return nil
}

type presenceSubscriptionData struct {
	Presence struct {
		Count int                        `json:"count"`
		IDs   []userID                   `json:"ids"`
		Hash  map[string]json.RawMessage `json:"hash"`
	} `json:"presence"`
}

type presenceMemberData struct {
	UserID   userID          `json:"user_id"`
	UserInfo json.RawMessage `json:"user_info,omitempty"`
}
