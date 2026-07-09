// Example: subscribe to a presence channel, signing auth locally with the
// app secret (common for a Go backend that also holds the Reverb secret).
package main

import (
	"context"
	"log"
	"time"

	pusher "github.com/djohts/pusher-go"
)

func main() {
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

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer client.Disconnect()

	ch, err := client.Subscribe(ctx, "presence-room")
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}

	ch.OnMemberAdded(func(m pusher.PresenceMember) {
		log.Printf("member joined: %s %s", m.UserID, m.UserInfo)
	})
	ch.OnMemberRemoved(func(m pusher.PresenceMember) {
		log.Printf("member left: %s", m.UserID)
	})

	log.Printf("current members: %v", ch.Members())

	// Client events require the server to have client_event support enabled
	// for the channel.
	if err := ch.Trigger("client-typing", map[string]bool{"typing": true}); err != nil {
		log.Printf("trigger: %v", err)
	}

	select {}
}
