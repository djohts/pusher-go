package pusher

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// httpAuthorizer builds an Authorizer that POSTs to the configured AuthURL.
// Its requests are cancelled when ctx ends.
func httpAuthorizer(ctx context.Context, c *Config) Authorizer {
	return func(socketID, channelName string) ([]byte, error) {
		form := url.Values{
			"socket_id":    {socketID},
			"channel_name": {channelName},
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.AuthURL, strings.NewReader(form.Encode()))
		if err != nil {
			return nil, fmt.Errorf("pusher: building auth request: %w", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		for k, vs := range c.AuthHeaders {
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		if c.AuthTransform != nil {
			if err := c.AuthTransform(req); err != nil {
				return nil, err
			}
		}
		hc := c.HTTPClient
		if hc == nil {
			hc = http.DefaultClient
		}
		resp, err := hc.Do(req)
		if err != nil {
			return nil, fmt.Errorf("pusher: auth request failed: %w", err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("pusher: reading auth response: %w", err)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("pusher: auth endpoint returned %d: %s", resp.StatusCode, bytes.TrimSpace(body))
		}
		return body, nil
	}
}

// localSecretAuthorizer builds an Authorizer that signs subscription
// requests locally using the app secret, exactly as documented at
// https://pusher.com/docs/channels/library_auth_reference/auth-signatures/ .
// This works identically against Reverb, since Reverb implements the same
// signing scheme.
func localSecretAuthorizer(c *Config, secret string, userData func(channelName string) (PresenceUserData, bool)) Authorizer {
	return func(socketID, channelName string) ([]byte, error) {
		var channelData string
		if isPresenceChannel(channelName) {
			if userData == nil {
				return nil, fmt.Errorf("pusher: presence channel %q requires PresenceUserData (see WithAppSecret)", channelName)
			}
			ud, ok := userData(channelName)
			if !ok {
				return nil, fmt.Errorf("pusher: no presence user data supplied for channel %q", channelName)
			}
			b, err := json.Marshal(ud)
			if err != nil {
				return nil, fmt.Errorf("pusher: marshalling presence user data: %w", err)
			}
			channelData = string(b)
		}

		stringToSign := socketID + ":" + channelName
		if channelData != "" {
			stringToSign += ":" + channelData
		}

		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(stringToSign))
		signature := hex.EncodeToString(mac.Sum(nil))

		auth := c.Key + ":" + signature

		resp := struct {
			Auth        string `json:"auth"`
			ChannelData string `json:"channel_data,omitempty"`
		}{Auth: auth, ChannelData: channelData}

		return json.Marshal(resp)
	}
}

type authResponsePayload struct {
	Auth        string `json:"auth"`
	ChannelData string `json:"channel_data,omitempty"`
}

func isPrivateChannel(name string) bool {
	return strings.HasPrefix(name, "private-") || strings.HasPrefix(name, "private-encrypted-")
}

func isPresenceChannel(name string) bool {
	return strings.HasPrefix(name, "presence-")
}

func isEncryptedChannel(name string) bool {
	return strings.HasPrefix(name, "private-encrypted-")
}

func requiresAuth(name string) bool {
	return isPrivateChannel(name) || isPresenceChannel(name)
}
