package pusher

import (
	"encoding/json"
	"testing"
)

func TestLocalSecretAuthorizerPrivateChannel(t *testing.T) {
	cfg := &Config{Key: "testkey"}
	authorizer := localSecretAuthorizer(cfg, "testsecret", nil)

	raw, err := authorizer("123.456", "private-chat")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var payload authResponsePayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("invalid json: %v", err)
	}

	// Signature must be deterministic for a given key/secret/socketID/channel.
	want := "testkey:" // prefix check
	if len(payload.Auth) <= len(want) || payload.Auth[:len(want)] != want {
		t.Fatalf("auth = %q, want prefix %q", payload.Auth, want)
	}
	if payload.ChannelData != "" {
		t.Fatalf("expected no channel_data for private channel, got %q", payload.ChannelData)
	}

	// Re-running with the same inputs must produce the same signature.
	raw2, _ := authorizer("123.456", "private-chat")
	if string(raw) != string(raw2) {
		t.Fatalf("signature not deterministic: %q vs %q", raw, raw2)
	}
}

func TestLocalSecretAuthorizerPresenceChannel(t *testing.T) {
	cfg := &Config{Key: "testkey"}
	authorizer := localSecretAuthorizer(cfg, "testsecret", func(channel string) (PresenceUserData, bool) {
		return PresenceUserData{UserID: "42", UserInfo: map[string]string{"name": "Ada"}}, true
	})

	raw, err := authorizer("123.456", "presence-room")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var payload authResponsePayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if payload.ChannelData == "" {
		t.Fatal("expected channel_data for presence channel")
	}
	var ud PresenceUserData
	if err := json.Unmarshal([]byte(payload.ChannelData), &ud); err != nil {
		t.Fatalf("invalid channel_data json: %v", err)
	}
	if ud.UserID != "42" {
		t.Fatalf("user_id = %q, want 42", ud.UserID)
	}
}

func TestChannelHelpers(t *testing.T) {
	cases := []struct {
		name              string
		private, presence bool
	}{
		{"my-channel", false, false},
		{"private-chat", true, false},
		{"private-encrypted-chat", true, false},
		{"presence-room", false, true},
	}
	for _, tc := range cases {
		if got := isPrivateChannel(tc.name); got != tc.private {
			t.Errorf("isPrivateChannel(%q) = %v, want %v", tc.name, got, tc.private)
		}
		if got := isPresenceChannel(tc.name); got != tc.presence {
			t.Errorf("isPresenceChannel(%q) = %v, want %v", tc.name, got, tc.presence)
		}
	}
}

func TestDecodeData(t *testing.T) {
	// Double-encoded string form (typical pusher wire format).
	got := decodeData(json.RawMessage(`"{\"foo\":1}"`))
	if string(got) != `{"foo":1}` {
		t.Fatalf("got %q", got)
	}
	// Raw object form.
	got = decodeData(json.RawMessage(`{"foo":1}`))
	if string(got) != `{"foo":1}` {
		t.Fatalf("got %q", got)
	}
}
