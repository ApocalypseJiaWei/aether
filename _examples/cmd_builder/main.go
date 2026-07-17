// Cmd builder example: type-safe ESL command construction without raw strings.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ApocalypseJiaWei/aether/esl"
	"github.com/ApocalypseJiaWei/aether/transport"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tr, err := transport.DialTCP(ctx, "127.0.0.1:8021", "ClueCon", nil)
	if err != nil {
		log.Fatalf("dial: %v", err)
	}
	defer tr.Close()

	// Typed command: no raw ESL strings needed
	resp, _ := tr.SendCommand(ctx, esl.CmdVar.API("status"))
	fmt.Printf("Status: %s\n", resp.Body[:60])

	// Complex command with functional options
	cmd := esl.CmdVar.SendMsg("uuid-1234",
		esl.CallCommand("execute"),
		esl.ExecuteApp("set", "myvar=hello"),
		esl.EventLock(true),
	)
	resp, _ = tr.SendCommand(ctx, cmd)
	fmt.Printf("SendMsg: %s\n", resp.Body)

	// Conference commands (via esl.CmdVar)
	resp, _ = tr.SendCommand(ctx, esl.CmdVar.ConferenceList("3000"))
	fmt.Printf("Conference list: %s\n", resp.Body)

	// Conference originate
	cmd2 := esl.CmdVar.ConferenceOriginate("3000", "user/1000")
	resp, _ = tr.SendCommand(ctx, cmd2)
	fmt.Printf("Conference originate: %s\n", resp.Body)
}
