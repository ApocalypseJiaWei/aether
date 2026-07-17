// Basic example: connect, originate a call, wait for events.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Connect to FreeSWITCH ESL
	pool, err := esl.NewPool(ctx, esl.PoolConfig{
		Addr:     "127.0.0.1:8021",
		Password: "ClueCon",
		Size:     2,
	})
	if err != nil {
		log.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	// Create a call
	call, err := pool.NewCall(ctx)
	if err != nil {
		log.Fatalf("new call: %v", err)
	}
	defer call.Close()

	// Originate to an echo test endpoint
	err = call.Originate(ctx, esl.OriginateRequest{
		Destination: "user/1000",
		App:         "echo",
		CallerID:    "01012345678",
	})
	if err != nil {
		log.Fatalf("originate: %v", err)
	}
	fmt.Printf("Call UUID: %s\n", call.UUID())

	// Wait for answer
	if err := call.WaitForAnswer(ctx); err != nil {
		log.Fatalf("wait answer: %v", err)
	}
	fmt.Println("Call answered!")

	// Wait for hangup
	info, err := call.WaitForHangup(ctx)
	if err != nil {
		log.Fatalf("wait hangup: %v", err)
	}
	fmt.Printf("Call ended: cause=%s\n", info.Cause)
}
