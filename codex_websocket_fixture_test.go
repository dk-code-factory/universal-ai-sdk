package agents

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/gorilla/websocket"
)

// Existing provider conformance scenarios now cross an actual WebSocket
// listener in a real subprocess. Only the test harness bridges its established
// JSON decoders; production preserves WebSocket message boundaries directly.
func fixtureCodexWebSocket() {
	if !contains(os.Args, "--listen") {
		return
	}
	argument := func(name string) string {
		for i, v := range os.Args {
			if v == name && i+1 < len(os.Args) {
				return os.Args[i+1]
			}
		}
		return ""
	}
	u, err := url.Parse(argument("--listen"))
	if err != nil || u.Scheme != "ws" || argument("--ws-auth") != "capability-token" {
		os.Exit(20)
	}
	listener, err := net.Listen("tcp", u.Host)
	if err != nil {
		os.Exit(21)
	}
	fmt.Fprintln(os.Stderr, "  listening on: ws://"+listener.Addr().String())
	accepted := make(chan *websocket.Conn, 1)
	upgrader := websocket.Upgrader{}
	go func() {
		_ = http.Serve(listener, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			digest := sha256.Sum256([]byte(token))
			if hex.EncodeToString(digest[:]) != argument("--ws-token-sha256") {
				http.Error(w, "unauthorized", 401)
				return
			}
			ws, err := upgrader.Upgrade(w, r, nil)
			if err == nil {
				accepted <- ws
			}
		}))
	}()
	ws := <-accepted
	input, inputWriter, err := os.Pipe()
	if err != nil {
		os.Exit(22)
	}
	outputReader, output, err := os.Pipe()
	if err != nil {
		os.Exit(23)
	}
	os.Stdin, os.Stdout = input, output
	go func() {
		defer inputWriter.Close()
		for {
			kind, data, err := ws.ReadMessage()
			if err != nil || kind != websocket.TextMessage {
				return
			}
			if _, err := inputWriter.Write(append(data, '\n')); err != nil {
				return
			}
		}
	}()
	go func() {
		defer ws.Close()
		scanner := bufio.NewScanner(outputReader)
		scanner.Buffer(make([]byte, 64<<10), 32<<20)
		for scanner.Scan() {
			if ws.WriteMessage(websocket.TextMessage, scanner.Bytes()) != nil {
				return
			}
		}
	}()
}
