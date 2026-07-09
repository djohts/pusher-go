// Example: connect to a self-hosted Reverb server and listen on a public channel.
package main

import (
	"context"
	"log"
	"time"

	pusher "github.com/djohts/pusher-go"
)

func main() {
	client := pusher.NewClient("app-key",
		pusher.WithHost("localhost", 8080), // Reverb default port
		pusher.WithTLS(false),
		pusher.WithLogger(pusher.NewStdLogger(true)),
	)

	client.OnStateChange(func(old, new pusher.ConnectionState) {
		log.Printf("connection state: %s -> %s", old, new)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer client.Disconnect()

	ch, err := client.Subscribe(ctx, "orders")
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}

	ch.Bind("order.created", func(data []byte) {
		log.Printf("order.created: %s", data)
	})

	select {}
}
