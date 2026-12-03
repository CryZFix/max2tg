package src

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWebSocketSequenceRolloverDrainsLastReply(t *testing.T) {
	lastRequest := make(chan error, 1)
	reply := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			lastRequest <- err
			return
		}
		defer ws.Close()
		ws.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, frame, err := ws.ReadMessage()
		if err == nil {
			var payload WebSocketPayload
			payload, err = decodeWebSocketFrame(frame)
			if err == nil && payload["seq"] != maxWebSocketSequence {
				err = fmt.Errorf("unexpected sequence: %v", payload["seq"])
			}
		}
		lastRequest <- err
		if err != nil {
			return
		}
		<-reply
		ack, err := buildWebSocketAcknowledgement(maxWebSocketSequence, uint16(PING), nil)
		if err == nil {
			ws.WriteMessage(websocket.BinaryMessage, ack)
		}
		// Keep the server socket open until the client closes it.
		ws.ReadMessage()
	}))
	defer server.Close()
	defer func() {
		select {
		case <-reply:
		default:
			close(reply)
		}
	}()

	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()

	connection := NewConnection(&Config{}, nil)
	connection.conn = ws
	connection.stopCh = make(chan struct{})
	connection.receiverDone = make(chan struct{})
	connection.manualStop = true // Prevent the read loop from dialing a real MAX server.
	connection.requestBuilder.seq = maxWebSocketSequence
	connection.connected.Store(true)
	go connection.receiveMessages(ws, connection.stopCh)

	result := make(chan error, 1)
	go func() {
		response, err := connection.sendAndReceive(connection.GetRequestBuilder().Ping(), 3*time.Second)
		if err == nil && response["seq"] != maxWebSocketSequence {
			err = fmt.Errorf("unexpected response sequence: %v", response)
		}
		result <- err
	}()
	select {
	case err := <-lastRequest:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("last valid request did not reach the server")
	}

	if err := connection.send(connection.GetRequestBuilder().Ping()); err != errWebSocketSequenceRollover {
		t.Fatalf("request at sequence %d returned %v", maxWebSocketSequence+1, err)
	}
	close(reply)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("last valid reply was lost: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("last valid reply was not delivered")
	}

	select {
	case <-connection.receiverDone:
	case <-time.After(3 * time.Second):
		t.Fatal("connection remained open after the last reply")
	}
}

func TestWebSocketFrameRejectsOutOfRangeSequences(t *testing.T) {
	for _, seq := range []int{-1, maxWebSocketSequence + 1} {
		if _, err := buildWebSocketFrame(nil, WebSocketPayload{"cmd": 0, "seq": seq, "opcode": int(PING)}); err == nil {
			t.Fatalf("encoded out-of-range sequence %d", seq)
		}
	}
}

func TestWebSocketRejectsRequestsFromPreviousSession(t *testing.T) {
	config := &Config{}
	old := NewRequestBuilder(config).Ping()
	connection := NewConnection(config, nil)
	connection.connected.Store(true)
	if _, err := connection.sendAndReceive(old, time.Second); err == nil || !strings.Contains(err.Error(), "previous connection") {
		t.Fatalf("sending a request from a previous session returned %v", err)
	}
	if len(connection.responseFutures) != 0 {
		t.Fatal("stale request registered a response waiter")
	}
}
