package proxy

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// injectOnAddon calls inject from its WebSocketMessage hook, once for each
// received message whose content is trigger.
type injectOnAddon struct {
	BaseAddon
	trigger string
	inject  func(f *Flow)
}

func (a *injectOnAddon) WebSocketMessage(f *Flow) {
	msg := lastMessage(f)
	if !msg.Injected && string(msg.Content) == a.trigger {
		a.inject(f)
	}
}

// flowAddon passes on each flow when its WebSocket connection starts and
// when it ends.
type flowAddon struct {
	BaseAddon
	started chan *Flow
	ended   chan *Flow
}

func newFlowAddon() *flowAddon {
	return &flowAddon{started: make(chan *Flow, 1), ended: make(chan *Flow, 1)}
}

func (a *flowAddon) WebSocketStart(f *Flow) { a.started <- f }
func (a *flowAddon) WebSocketEnd(f *Flow)   { a.ended <- f }

func waitFlow(t *testing.T, ch chan *Flow) *Flow {
	t.Helper()
	select {
	case f := <-ch:
		return f
	case <-time.After(3 * time.Second):
		t.Fatal("no flow arrived")
		return nil
	}
}

// recordedMessage is one message as a WebSocketMessage hook saw it.
type recordedMessage struct {
	content    string
	fromClient bool
	injected   bool
}

// recorderAddon records every message its WebSocketMessage hook sees.
type recorderAddon struct {
	BaseAddon
	mu   sync.Mutex
	seen []recordedMessage
}

func (a *recorderAddon) WebSocketMessage(f *Flow) {
	msg := lastMessage(f)
	a.mu.Lock()
	a.seen = append(a.seen, recordedMessage{string(msg.Content), msg.FromClient, msg.Injected})
	a.mu.Unlock()
}

func (a *recorderAddon) get() []recordedMessage {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]recordedMessage(nil), a.seen...)
}

// echoPrefixed sends each message it receives back with "echo:" before it.
func echoPrefixed(conn *websocket.Conn) {
	defer conn.Close()
	for {
		msgType, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		if err := conn.WriteMessage(msgType, append([]byte("echo:"), msg...)); err != nil {
			return
		}
	}
}

// TestWebSocketInjectToClientFromHook checks that a hook can send the client
// a message that the server never sent.
func TestWebSocketInjectToClientFromHook(t *testing.T) {
	addon := &injectOnAddon{trigger: "ping", inject: func(f *Flow) {
		if err := f.WebSocket.InjectToClient(websocket.TextMessage, []byte("from proxy")); err != nil {
			t.Errorf("InjectToClient: %v", err)
		}
	}}
	conn := dialMutationTest(t, pushThenRead(), addon)

	send(t, conn, "ping")
	if got := readText(t, conn); got != "from proxy" {
		t.Fatalf("client received %q, want %q", got, "from proxy")
	}
	expectNothing(t, conn)
}

// TestWebSocketInjectToServerFromHook checks that a hook can send the server
// a message that the client never sent.
func TestWebSocketInjectToServerFromHook(t *testing.T) {
	addon := &injectOnAddon{trigger: "hello", inject: func(f *Flow) {
		if err := f.WebSocket.InjectToServer(websocket.TextMessage, []byte("from proxy")); err != nil {
			t.Errorf("InjectToServer: %v", err)
		}
	}}
	server := func(conn *websocket.Conn) {
		if err := conn.WriteMessage(websocket.TextMessage, []byte("hello")); err != nil {
			return
		}
		echoPrefixed(conn)
	}
	conn := dialMutationTest(t, server, addon)

	if got := readText(t, conn); got != "hello" {
		t.Fatalf("client received %q, want %q", got, "hello")
	}
	if got := readText(t, conn); got != "echo:from proxy" {
		t.Fatalf("client received %q, want the server's echo of the injected message", got)
	}
}

// TestWebSocketInjectFromOutsideHook checks that code outside a hook can
// inject, and that the message keeps its type.
func TestWebSocketInjectFromOutsideHook(t *testing.T) {
	flows := newFlowAddon()
	conn := dialMutationTest(t, pushThenRead(), flows)
	f := waitFlow(t, flows.started)

	payload := []byte{0x00, 0xff, 0x10}
	if err := f.WebSocket.InjectToClient(websocket.BinaryMessage, payload); err != nil {
		t.Fatalf("InjectToClient: %v", err)
	}
	msgType, got := readMessage(t, conn)
	if msgType != websocket.BinaryMessage || string(got) != string(payload) {
		t.Fatalf("client received type %d %v, want binary %v", msgType, got, payload)
	}
}

// startInjector injects a message to the client when the connection starts.
type startInjector struct {
	BaseAddon
	err chan error
}

func (a *startInjector) WebSocketStart(f *Flow) {
	a.err <- f.WebSocket.InjectToClient(websocket.TextMessage, []byte("welcome"))
}

// TestWebSocketInjectAtStart checks that a message injected from
// WebSocketStart, before the relay runs, is delivered.
func TestWebSocketInjectAtStart(t *testing.T) {
	addon := &startInjector{err: make(chan error, 1)}
	conn := dialMutationTest(t, pushThenRead(), addon)

	if err := <-addon.err; err != nil {
		t.Fatalf("InjectToClient: %v", err)
	}
	if got := readText(t, conn); got != "welcome" {
		t.Fatalf("client received %q, want %q", got, "welcome")
	}
}

// TestWebSocketInjectedMessageIsRecordedAndHooked checks that an injected
// message is recorded with Injected set and the direction it travels, and
// that the hooks run for it.
func TestWebSocketInjectedMessageIsRecordedAndHooked(t *testing.T) {
	injector := &injectOnAddon{trigger: "ping", inject: func(f *Flow) {
		f.WebSocket.InjectToClient(websocket.TextMessage, []byte("to client"))
		f.WebSocket.InjectToServer(websocket.TextMessage, []byte("to server"))
	}}
	recorder := &recorderAddon{}
	flows := newFlowAddon()
	conn := dialMutationTest(t, pushThenRead(), injector, recorder, flows)

	send(t, conn, "ping")
	if got := readText(t, conn); got != "to client" {
		t.Fatalf("client received %q, want %q", got, "to client")
	}
	// The message to the server is still on its way through the hooks.
	for deadline := time.Now().Add(3 * time.Second); len(recorder.get()) < 3 && time.Now().Before(deadline); {
		time.Sleep(5 * time.Millisecond)
	}
	conn.Close()
	f := waitFlow(t, flows.ended)

	want := []recordedMessage{
		{"ping", true, false},
		{"to client", false, true},
		{"to server", true, true},
	}
	if got := recorder.get(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("hooks saw %v, want %v", got, want)
	}
	var recorded []recordedMessage
	for _, m := range f.WebSocket.Messages {
		recorded = append(recorded, recordedMessage{string(m.Content), m.FromClient, m.Injected})
	}
	if fmt.Sprint(recorded) != fmt.Sprint(want) {
		t.Fatalf("flow recorded %v, want %v", recorded, want)
	}
}

// injectedEditor rewrites or drops injected messages.
type injectedEditor struct {
	BaseAddon
}

func (*injectedEditor) WebSocketMessage(f *Flow) {
	msg := lastMessage(f)
	if !msg.Injected {
		return
	}
	switch string(msg.Content) {
	case "rewrite me":
		msg.Content = []byte("rewritten")
	case "drop me":
		msg.Dropped = true
	}
}

// TestWebSocketHooksChangeInjectedMessage checks that a hook can rewrite or
// drop an injected message, as it can a received one.
func TestWebSocketHooksChangeInjectedMessage(t *testing.T) {
	injector := &injectOnAddon{trigger: "ping", inject: func(f *Flow) {
		f.WebSocket.InjectToClient(websocket.TextMessage, []byte("drop me"))
		f.WebSocket.InjectToClient(websocket.TextMessage, []byte("rewrite me"))
	}}
	conn := dialMutationTest(t, pushThenRead(), injector, &injectedEditor{})

	send(t, conn, "ping")
	if got := readText(t, conn); got != "rewritten" {
		t.Fatalf("client received %q, want %q", got, "rewritten")
	}
	expectNothing(t, conn)
}

// TestWebSocketInjectKeepsOrder checks that messages injected to one peer
// arrive in the order they were injected.
func TestWebSocketInjectKeepsOrder(t *testing.T) {
	injector := &injectOnAddon{trigger: "ping", inject: func(f *Flow) {
		for _, m := range []string{"one", "two", "three"} {
			f.WebSocket.InjectToClient(websocket.TextMessage, []byte(m))
		}
	}}
	conn := dialMutationTest(t, pushThenRead(), injector)

	send(t, conn, "ping")
	for _, want := range []string{"one", "two", "three"} {
		if got := readText(t, conn); got != want {
			t.Fatalf("client received %q, want %q", got, want)
		}
	}
}

// TestWebSocketInjectCopiesContent checks that the caller can reuse its
// buffer as soon as the call returns.
func TestWebSocketInjectCopiesContent(t *testing.T) {
	injector := &injectOnAddon{trigger: "ping", inject: func(f *Flow) {
		buf := []byte("original")
		f.WebSocket.InjectToClient(websocket.TextMessage, buf)
		copy(buf, "CHANGED!")
	}}
	conn := dialMutationTest(t, pushThenRead(), injector)

	send(t, conn, "ping")
	if got := readText(t, conn); got != "original" {
		t.Fatalf("client received %q, want %q", got, "original")
	}
}

// TestWebSocketInjectAfterEnd checks that injecting fails once the
// connection has ended.
func TestWebSocketInjectAfterEnd(t *testing.T) {
	flows := newFlowAddon()
	conn := dialMutationTest(t, pushThenRead(), flows)
	conn.Close()
	f := waitFlow(t, flows.ended)

	if err := f.WebSocket.InjectToClient(websocket.TextMessage, []byte("late")); !errors.Is(err, ErrWebSocketClosed) {
		t.Fatalf("InjectToClient after end returned %v, want ErrWebSocketClosed", err)
	}
	if err := f.WebSocket.InjectToServer(websocket.TextMessage, []byte("late")); !errors.Is(err, ErrWebSocketClosed) {
		t.Fatalf("InjectToServer after end returned %v, want ErrWebSocketClosed", err)
	}
	if n := len(f.WebSocket.Messages); n != 0 {
		t.Fatalf("flow recorded %d messages, want none", n)
	}
}

// TestWebSocketInjectWithoutConnection checks that a WebSocketData that no
// relay is serving refuses to inject.
func TestWebSocketInjectWithoutConnection(t *testing.T) {
	var data WebSocketData
	if err := data.InjectToClient(websocket.TextMessage, []byte("x")); !errors.Is(err, ErrWebSocketClosed) {
		t.Fatalf("InjectToClient returned %v, want ErrWebSocketClosed", err)
	}
}

// TestWebSocketInjectRejectsControlTypes checks that only text and binary
// messages can be injected.
func TestWebSocketInjectRejectsControlTypes(t *testing.T) {
	flows := newFlowAddon()
	conn := dialMutationTest(t, pushThenRead(), flows)
	f := waitFlow(t, flows.started)

	for _, msgType := range []int{websocket.CloseMessage, websocket.PingMessage, websocket.PongMessage, 0} {
		err := f.WebSocket.InjectToClient(msgType, nil)
		if err == nil || errors.Is(err, ErrWebSocketClosed) {
			t.Fatalf("InjectToClient with type %d returned %v, want a type error", msgType, err)
		}
	}
	expectNothing(t, conn)
}

// TestWebSocketInjectQueueFull checks that injecting fails, without
// blocking, when more messages are waiting than the queue holds.
func TestWebSocketInjectQueueFull(t *testing.T) {
	old := webSocketInjectQueueSize
	webSocketInjectQueueSize = 2
	t.Cleanup(func() { webSocketInjectQueueSize = old })

	// The relay cannot take a message from the queue for its hooks while
	// this hook runs, apart from one it may already have taken. So of four
	// messages, at most three are accepted.
	errs := make(chan error, 4)
	injector := &injectOnAddon{trigger: "ping", inject: func(f *Flow) {
		for i := 0; i < 4; i++ {
			errs <- f.WebSocket.InjectToClient(websocket.TextMessage, []byte("x"))
		}
	}}
	conn := dialMutationTest(t, pushThenRead(), injector)

	send(t, conn, "ping")
	var last error
	for i := 0; i < 4; i++ {
		select {
		case last = <-errs:
		case <-time.After(3 * time.Second):
			t.Fatal("the hook did not finish: InjectToClient blocked")
		}
		if i < 2 && last != nil {
			t.Fatalf("injection %d returned %v, want nil", i+1, last)
		}
	}
	if !errors.Is(last, ErrWebSocketInjectQueueFull) {
		t.Fatalf("fourth injection returned %v, want ErrWebSocketInjectQueueFull", last)
	}
}

// TestWebSocketInjectUnderLoad injects in both directions from several
// goroutines while both peers send. It is here for the race detector.
func TestWebSocketInjectUnderLoad(t *testing.T) {
	const n = 50
	flows := newFlowAddon()
	conn := dialMutationTest(t, echoPrefixed, flows)
	f := waitFlow(t, flows.started)

	inject := func(to func(int, []byte) error) {
		for i := 0; i < n; i++ {
			for {
				err := to(websocket.TextMessage, []byte("injected"))
				if err == nil {
					break
				}
				if !errors.Is(err, ErrWebSocketInjectQueueFull) {
					t.Errorf("inject: %v", err)
					return
				}
				time.Sleep(time.Millisecond)
			}
		}
	}
	go inject(f.WebSocket.InjectToClient)
	go inject(f.WebSocket.InjectToServer)
	go func() {
		for i := 0; i < n; i++ {
			if err := conn.WriteMessage(websocket.TextMessage, []byte("sent")); err != nil {
				return
			}
		}
	}()

	// The client receives n injected messages, the echoes of the n it sent,
	// and the echoes of the n injected to the server.
	counts := map[string]int{}
	for i := 0; i < 3*n; i++ {
		counts[readText(t, conn)]++
	}
	want := map[string]int{"injected": n, "echo:sent": n, "echo:injected": n}
	if fmt.Sprint(counts) != fmt.Sprint(want) {
		t.Fatalf("client received %v, want %v", counts, want)
	}
}
