package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	log "github.com/sirupsen/logrus"
)

// mutationTestPort picks the proxy's port for each test from 29120-29139, in
// turn, as the other tests in this package use fixed ports.
var mutationTestPort atomic.Int32

// dialMutationTest starts a WebSocket server that runs handler and a proxy
// with the given addons, then connects a client to the server through the
// proxy.
func dialMutationTest(t *testing.T, handler func(*websocket.Conn), addons ...Addon) *websocket.Conn {
	t.Helper()
	log.SetLevel(log.ErrorLevel)

	wsServer := testWebSocketServer(t, handler)
	t.Cleanup(wsServer.Close)
	wsURL, err := url.Parse(wsServer.URL)
	if err != nil {
		t.Fatal(err)
	}

	addr := fmt.Sprintf("127.0.0.1:%d", 29120+mutationTestPort.Add(1)%20)
	proxy, err := NewProxy(&Options{Addr: addr})
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range addons {
		proxy.AddAddon(a)
	}
	go proxy.Start()
	t.Cleanup(func() { proxy.Close() })
	time.Sleep(100 * time.Millisecond)

	proxyURL := &url.URL{Scheme: "http", Host: addr}
	dialer := &websocket.Dialer{Proxy: http.ProxyURL(proxyURL), HandshakeTimeout: 5 * time.Second}
	conn, _, err := dialer.Dial("ws://"+wsURL.Host+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// readMessage reads the next message, failing the test if none arrives in
// time.
func readMessage(t *testing.T, conn *websocket.Conn) (int, []byte) {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	msgType, msg, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("no message received: %v", err)
	}
	return msgType, msg
}

func readText(t *testing.T, conn *websocket.Conn) string {
	t.Helper()
	_, msg := readMessage(t, conn)
	return string(msg)
}

// expectNothing fails the test if another message arrives soon.
func expectNothing(t *testing.T, conn *websocket.Conn) {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	if _, msg, err := conn.ReadMessage(); err == nil {
		t.Fatalf("unexpected message %q", msg)
	}
}

func send(t *testing.T, conn *websocket.Conn, msgs ...string) {
	t.Helper()
	for _, m := range msgs {
		if err := conn.WriteMessage(websocket.TextMessage, []byte(m)); err != nil {
			t.Fatal(err)
		}
	}
}

// pushThenRead sends the given messages to the client, then reads from it
// until the connection closes.
func pushThenRead(payloads ...string) func(*websocket.Conn) {
	return func(conn *websocket.Conn) {
		defer conn.Close()
		for _, p := range payloads {
			if err := conn.WriteMessage(websocket.TextMessage, []byte(p)); err != nil {
				return
			}
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}
}

func lastMessage(f *Flow) *WebSocketMessage {
	return f.WebSocket.Messages[len(f.WebSocket.Messages)-1]
}

// rewriteAddon rewrites or drops messages in one direction from its
// WebSocketMessage hook.
type rewriteAddon struct {
	BaseAddon
	fromClient   bool
	rewrite      map[string]string // content -> replacement
	dropContains string            // drop messages that contain this
}

func (a *rewriteAddon) WebSocketMessage(f *Flow) {
	msg := lastMessage(f)
	if msg.FromClient != a.fromClient {
		return
	}
	if a.dropContains != "" && strings.Contains(string(msg.Content), a.dropContains) {
		msg.Dropped = true
		return
	}
	if to, ok := a.rewrite[string(msg.Content)]; ok {
		msg.Content = []byte(to)
	}
}

// TestWebSocketHookRewritesClientMessage checks that the server receives a
// client message as a hook rewrote it: longer, shorter, the same length or
// empty. The echo server sends back what it received. (T-1)
func TestWebSocketHookRewritesClientMessage(t *testing.T) {
	for _, tc := range []struct{ name, from, to string }{
		{"longer", "hello", "a much longer world"},
		{"same length", "foo", "bar"},
		{"shorter", "hello", "hi"},
		{"empty", "hello", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := dialMutationTest(t, testEchoWebSocketHandler(t),
				&rewriteAddon{fromClient: true, rewrite: map[string]string{tc.from: tc.to}})
			send(t, conn, tc.from)
			if got := readText(t, conn); got != tc.to {
				t.Fatalf("server received %q, want %q", got, tc.to)
			}
		})
	}
}

// binaryRewriter replaces the content of binary client messages.
type binaryRewriter struct {
	BaseAddon
	to []byte
}

func (a *binaryRewriter) WebSocketMessage(f *Flow) {
	if msg := lastMessage(f); msg.FromClient && msg.Type == websocket.BinaryMessage {
		msg.Content = a.to
	}
}

// TestWebSocketHookRewritesBinaryMessage checks that a rewritten binary
// message keeps its type and arrives byte for byte, including when the hook
// sets Content to nil, which forwards an empty message. (T-1)
func TestWebSocketHookRewritesBinaryMessage(t *testing.T) {
	for _, tc := range []struct {
		name string
		to   []byte
	}{
		{"bytes", []byte{0x00, 0xff, 0x10, 0x80, 0x00}},
		{"nil", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := dialMutationTest(t, testEchoWebSocketHandler(t), &binaryRewriter{to: tc.to})
			if err := conn.WriteMessage(websocket.BinaryMessage, []byte{1, 2, 3}); err != nil {
				t.Fatal(err)
			}
			msgType, got := readMessage(t, conn)
			if msgType != websocket.BinaryMessage || !bytes.Equal(got, tc.to) {
				t.Fatalf("server received type %d %v, want binary %v", msgType, got, tc.to)
			}
		})
	}
}

// TestWebSocketHookDropsClientMessage checks that a dropped client message
// never reaches the server, and that later messages still do. (T-2)
func TestWebSocketHookDropsClientMessage(t *testing.T) {
	conn := dialMutationTest(t, testEchoWebSocketHandler(t),
		&rewriteAddon{fromClient: true, dropContains: "SECRET"})
	send(t, conn, "SECRET payload", "normal")
	if got := readText(t, conn); got != "normal" {
		t.Fatalf("server received %q first, want %q", got, "normal")
	}
	expectNothing(t, conn)
}

// TestWebSocketHookRewritesAndDropsServerMessages checks the same for
// messages from the server: one is dropped and the next is rewritten. (T-2)
func TestWebSocketHookRewritesAndDropsServerMessages(t *testing.T) {
	conn := dialMutationTest(t, pushThenRead("DROP_ME", "SERVER_SECRET"),
		&rewriteAddon{dropContains: "DROP_ME", rewrite: map[string]string{"SERVER_SECRET": "REDACTED"}})
	if got := readText(t, conn); got != "REDACTED" {
		t.Fatalf("client received %q, want %q", got, "REDACTED")
	}
	expectNothing(t, conn)
}

// prefixAddon prefixes the content of client messages.
type prefixAddon struct {
	BaseAddon
	prefix string
}

func (a *prefixAddon) WebSocketMessage(f *Flow) {
	if msg := lastMessage(f); msg.FromClient {
		msg.Content = append([]byte(a.prefix), msg.Content...)
	}
}

// TestWebSocketHooksSeeEarlierChanges checks that each hook sees the changes
// made by the hooks of addons added before it. (T-3)
func TestWebSocketHooksSeeEarlierChanges(t *testing.T) {
	conn := dialMutationTest(t, testEchoWebSocketHandler(t),
		&rewriteAddon{fromClient: true, rewrite: map[string]string{"start": "A"}},
		&prefixAddon{prefix: "B:"})
	send(t, conn, "start")
	if got := readText(t, conn); got != "B:A" {
		t.Fatalf("server received %q, want %q", got, "B:A")
	}
}

// undropAddon counts the client messages it sees and clears Dropped on them.
type undropAddon struct {
	BaseAddon
	mu   sync.Mutex
	seen []observedMessage
}

func (a *undropAddon) WebSocketMessage(f *Flow) {
	msg := lastMessage(f)
	if !msg.FromClient {
		return
	}
	a.mu.Lock()
	a.seen = append(a.seen, observedMessage{string(msg.Content), msg.Dropped})
	a.mu.Unlock()
	msg.Dropped = false
}

// TestWebSocketLastHookDecidesDrop checks that every hook still runs after an
// earlier one drops a message, and that the last value of Dropped decides
// whether the message is forwarded. (T-3)
func TestWebSocketLastHookDecidesDrop(t *testing.T) {
	undrop := &undropAddon{}
	conn := dialMutationTest(t, testEchoWebSocketHandler(t),
		&rewriteAddon{fromClient: true, dropContains: "drop me"}, undrop)
	send(t, conn, "drop me")
	if got := readText(t, conn); got != "drop me" {
		t.Fatalf("server received %q, want %q", got, "drop me")
	}
	undrop.mu.Lock()
	defer undrop.mu.Unlock()
	if want := []observedMessage{{"drop me", true}}; len(undrop.seen) != 1 || undrop.seen[0] != want[0] {
		t.Fatalf("later hook saw %v, want %v", undrop.seen, want)
	}
}

// observedMessage is what a WebSocketMessage hook saw.
type observedMessage struct {
	content string
	dropped bool
}

// observerAddon records what its WebSocketMessage hook sees for each client
// message, and passes the flow on when it ends.
type observerAddon struct {
	BaseAddon
	mu       sync.Mutex
	observed []observedMessage
	ended    chan *Flow
}

func (a *observerAddon) WebSocketMessage(f *Flow) {
	msg := lastMessage(f)
	if !msg.FromClient {
		return
	}
	a.mu.Lock()
	a.observed = append(a.observed, observedMessage{string(msg.Content), msg.Dropped})
	a.mu.Unlock()
}

func (a *observerAddon) WebSocketEnd(f *Flow) {
	if a.ended != nil {
		a.ended <- f
	}
}

func (a *observerAddon) get() []observedMessage {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]observedMessage(nil), a.observed...)
}

func equalObserved(a, b []observedMessage) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestWebSocketObserversSeeAddonOrder checks that an observer added before a
// changing addon sees the message as received, one added after it sees the
// change, and the recorded flow holds the final message. (T-3)
func TestWebSocketObserversSeeAddonOrder(t *testing.T) {
	before := &observerAddon{}
	after := &observerAddon{ended: make(chan *Flow, 1)}
	conn := dialMutationTest(t, testEchoWebSocketHandler(t),
		before,
		&rewriteAddon{fromClient: true, rewrite: map[string]string{"orig": "REWRITTEN"}, dropContains: "drop me"},
		after)
	send(t, conn, "drop me", "orig")
	if got := readText(t, conn); got != "REWRITTEN" {
		t.Fatalf("server received %q, want %q", got, "REWRITTEN")
	}
	conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))

	var f *Flow
	select {
	case f = <-after.ended:
	case <-time.After(5 * time.Second):
		t.Fatal("WebSocketEnd did not run")
	}

	received := []observedMessage{{"drop me", false}, {"orig", false}}
	final := []observedMessage{{"drop me", true}, {"REWRITTEN", false}}
	if got := before.get(); !equalObserved(got, received) {
		t.Fatalf("observer before the change saw %v, want %v", got, received)
	}
	if got := after.get(); !equalObserved(got, final) {
		t.Fatalf("observer after the change saw %v, want %v", got, final)
	}
	var recorded []observedMessage
	for _, m := range f.WebSocket.Messages {
		if m.FromClient {
			recorded = append(recorded, observedMessage{string(m.Content), m.Dropped})
		}
	}
	if !equalObserved(recorded, final) {
		t.Fatalf("flow recorded %v, want %v", recorded, final)
	}
}

// flagRecorder records the flags of each client message as its hook first
// sees it, then marks the message injected.
type flagRecorder struct {
	BaseAddon
	mu    sync.Mutex
	flags [][2]bool
}

func (a *flagRecorder) WebSocketMessage(f *Flow) {
	msg := lastMessage(f)
	if !msg.FromClient {
		return
	}
	a.mu.Lock()
	a.flags = append(a.flags, [2]bool{msg.Dropped, msg.Injected})
	a.mu.Unlock()
	msg.Injected = true
}

// TestWebSocketInjectedIsOnlyALabel checks that received messages start with
// both flags false, and that setting Injected neither changes nor repeats
// the forwarded message. (T-4)
func TestWebSocketInjectedIsOnlyALabel(t *testing.T) {
	rec := &flagRecorder{}
	conn := dialMutationTest(t, testEchoWebSocketHandler(t), rec)
	send(t, conn, "one", "two")
	for _, want := range []string{"one", "two"} {
		if got := readText(t, conn); got != want {
			t.Fatalf("server received %q, want %q", got, want)
		}
	}
	expectNothing(t, conn)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.flags) != 2 || rec.flags[0] != [2]bool{} || rec.flags[1] != [2]bool{} {
		t.Fatalf("hooks saw flags %v, want both false on both messages", rec.flags)
	}
}

// TestWebSocketMessageMarshalJSONFlags checks that the JSON form includes
// "dropped" and "injected" only when true, independently, and leaves the
// other fields unchanged. (T-4)
func TestWebSocketMessageMarshalJSONFlags(t *testing.T) {
	for _, tc := range []struct {
		dropped, injected bool
	}{{false, false}, {true, false}, {false, true}, {true, true}} {
		m := newWebSocketMessage(websocket.TextMessage, []byte("hi"), true)
		m.Dropped, m.Injected = tc.dropped, tc.injected
		b, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]interface{}
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		for key, want := range map[string]bool{"dropped": tc.dropped, "injected": tc.injected} {
			v, present := got[key]
			if present != want || (present && v != true) {
				t.Fatalf("%+v: got %s, want %q present=%v", tc, b, key, want)
			}
		}
		if got["type"] != float64(websocket.TextMessage) || got["content"] != "hi" || got["fromClient"] != true || got["timestamp"] == nil {
			t.Fatalf("%+v: other fields changed: %s", tc, b)
		}
	}
}

// echoAndPush echoes client messages and, at the same time, sends its own
// "SERVER_PUSH" messages, so both directions of the relay are busy at once.
func echoAndPush(conn *websocket.Conn) {
	defer conn.Close()
	var writeMu sync.Mutex
	write := func(mt int, data []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteMessage(mt, data)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			mt, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if err := write(mt, msg); err != nil {
				return
			}
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
		}
		if err := write(websocket.TextMessage, []byte("SERVER_PUSH")); err != nil {
			return
		}
	}
}

// contentReader reads the content of every message in its WebSocketMessage
// hook, as LogAddon and the web UI do.
type contentReader struct {
	BaseAddon
}

func (*contentReader) WebSocketMessage(f *Flow) {
	_ = len(lastMessage(f).Content)
}

// TestWebSocketHookUnderLoadInBothDirections has both directions busy at
// once: the client sends 200 messages while the server sends its own
// nonstop. The hook must change exactly the client messages, so the client
// receives only "C:ping" and unchanged "SERVER_PUSH" messages. Run with
// -race, it also checks that a hook changing Content does not race a hook
// for the other direction reading it. (T-5)
func TestWebSocketHookUnderLoadInBothDirections(t *testing.T) {
	conn := dialMutationTest(t, echoAndPush, &contentReader{}, &prefixAddon{prefix: "C:"})

	const n = 200
	go func() {
		for i := 0; i < n; i++ {
			if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
				return
			}
		}
	}()

	var gotClient, gotServer int
	deadline := time.Now().Add(10 * time.Second)
	for gotClient < n {
		if time.Now().After(deadline) {
			t.Fatalf("timed out with %d of %d client messages back", gotClient, n)
		}
		switch msg := readText(t, conn); msg {
		case "C:ping":
			gotClient++
		case "SERVER_PUSH":
			gotServer++
		default:
			t.Fatalf("unexpected message %q", msg)
		}
	}
	if gotServer == 0 {
		t.Fatal("no server messages arrived while the client messages were relayed")
	}
}
