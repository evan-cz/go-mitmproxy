package proxy

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sync"
	"time"

	uuid "github.com/google/uuid"
	"github.com/gorilla/websocket"
)

// flow http request
type Request struct {
	Method string
	URL    *url.URL
	Proto  string
	Header http.Header
	Body   []byte

	raw *http.Request
}

func newRequest(req *http.Request) *Request {
	return &Request{
		Method: req.Method,
		URL:    req.URL,
		Proto:  req.Proto,
		Header: req.Header,
		raw:    req,
	}
}

func (r *Request) Raw() *http.Request {
	return r.raw
}

func (req *Request) MarshalJSON() ([]byte, error) {
	r := make(map[string]interface{})
	r["method"] = req.Method
	r["url"] = req.URL.String()
	r["proto"] = req.Proto
	r["header"] = req.Header
	return json.Marshal(r)
}

func (req *Request) UnmarshalJSON(data []byte) error {
	r := make(map[string]interface{})
	err := json.Unmarshal(data, &r)
	if err != nil {
		return err
	}

	rawurl, ok := r["url"].(string)
	if !ok {
		return errors.New("url parse error")
	}
	u, err := url.Parse(rawurl)
	if err != nil {
		return err
	}

	rawheader, ok := r["header"].(map[string]interface{})
	if !ok {
		return errors.New("rawheader parse error")
	}

	header := make(map[string][]string)
	for k, v := range rawheader {
		vals, ok := v.([]interface{})
		if !ok {
			return errors.New("header parse error")
		}

		svals := make([]string, 0)
		for _, val := range vals {
			sval, ok := val.(string)
			if !ok {
				return errors.New("header parse error")
			}
			svals = append(svals, sval)
		}
		header[k] = svals
	}

	*req = Request{
		Method: r["method"].(string),
		URL:    u,
		Proto:  r["proto"].(string),
		Header: header,
	}
	return nil
}

// flow http response
type Response struct {
	StatusCode int         `json:"statusCode"`
	Header     http.Header `json:"header"`
	Body       []byte      `json:"-"`
	BodyReader io.Reader

	close bool // connection close
}

// flow
type Flow struct {
	Id          uuid.UUID
	ConnContext *ConnContext
	Request     *Request
	Response    *Response
	WebSocket   *WebSocketData
	SSE         *SSEData // Server-Sent Events data

	// SkipSSEParsing disables automatic SSE parsing, event storage and SSE hooks.
	// Set it synchronously in Requestheaders or Responseheaders, before response
	// streaming starts. Headers, bytes and streaming selection are unchanged.
	SkipSSEParsing bool

	// https://docs.mitmproxy.org/stable/overview-features/#streaming
	// 如果为 true，则不缓冲 Request.Body 和 Response.Body，且不进入之后的 Addon.Request 和 Addon.Response
	Stream            bool
	UseSeparateClient bool // use separate http client to send http request
	StartTime         time.Time
	done              chan struct{}
}

func newFlow() *Flow {
	return &Flow{
		Id:        uuid.New(),
		StartTime: time.Now(),
		done:      make(chan struct{}),
	}
}

func (f *Flow) Done() <-chan struct{} {
	return f.done
}

func (f *Flow) finish() {
	close(f.done)
}

func (f *Flow) MarshalJSON() ([]byte, error) {
	j := make(map[string]interface{})
	j["id"] = f.Id
	j["request"] = f.Request
	j["response"] = f.Response
	return json.Marshal(j)
}

type WebSocketMessage struct {
	Type       int
	Content    []byte
	FromClient bool
	Timestamp  time.Time

	// Dropped, when a WebSocketMessage hook sets it, stops the relay from
	// forwarding the message. The message stays recorded.
	Dropped bool
	// Injected marks a message that an addon created with InjectToClient or
	// InjectToServer, rather than one received from a peer. Setting it does
	// not send anything.
	Injected bool
}

func (m *WebSocketMessage) MarshalJSON() ([]byte, error) {
	typeAlias := struct {
		Type       int    `json:"type"`
		Content    string `json:"content"`    // base64 encoded
		FromClient bool   `json:"fromClient"`
		Timestamp  string `json:"timestamp"`
		Dropped    bool   `json:"dropped,omitempty"`
		Injected   bool   `json:"injected,omitempty"`
	}{
		Type:       m.Type,
		Content:    string(m.Content), // []byte 会被编码为 base64
		FromClient: m.FromClient,
		Timestamp:  m.Timestamp.Format(time.RFC3339Nano),
		Dropped:    m.Dropped,
		Injected:   m.Injected,
	}
	return json.Marshal(typeAlias)
}

func newWebSocketMessage(msgType int, content []byte, fromClient bool) *WebSocketMessage {
	return &WebSocketMessage{
		Type:       msgType,
		Content:    content,
		FromClient: fromClient,
		Timestamp:  time.Now(),
	}
}

// ErrWebSocketClosed is returned when a message is injected into a WebSocket
// connection that has ended, or into a WebSocketData that no connection uses.
var ErrWebSocketClosed = errors.New("websocket connection is closed")

// ErrWebSocketInjectQueueFull is returned when a message is injected while
// too many injected messages are still waiting for their hooks. The caller
// can try again later.
var ErrWebSocketInjectQueueFull = errors.New("websocket inject queue is full")

// webSocketInjectQueueSize is how many injected messages can wait for their
// hooks on one connection. A variable so tests can shorten it.
var webSocketInjectQueueSize = 256

// webSocketInjection is a message waiting to be injected.
type webSocketInjection struct {
	msgType  int
	content  []byte
	toClient bool
}

type WebSocketData struct {
	// Messages records every WebSocket message of the flow. Once its hooks
	// have run, a message's Content is what was forwarded, unless Dropped is
	// set.
	Messages []*WebSocketMessage

	mu sync.Mutex
	// injections holds the messages waiting to be injected. It is nil when
	// no connection will send them: before the relay sets the data up, and
	// after the connection has ended.
	injections chan webSocketInjection
}

func newWebSocketData() *WebSocketData {
	return &WebSocketData{
		Messages:   make([]*WebSocketMessage, 0),
		injections: make(chan webSocketInjection, webSocketInjectQueueSize),
	}
}

// addMessage records a new message and returns it, so that the relay can
// forward the message as the hooks leave it.
func (wsData *WebSocketData) addMessage(msgType int, content []byte, fromClient, injected bool) *WebSocketMessage {
	msg := newWebSocketMessage(msgType, content, fromClient)
	msg.Injected = injected
	wsData.mu.Lock()
	defer wsData.mu.Unlock()
	wsData.Messages = append(wsData.Messages, msg)
	return msg
}

// InjectToClient sends the client a message that the server did not send.
// msgType is websocket.TextMessage or websocket.BinaryMessage.
//
// The message is recorded in Messages with Injected set and FromClient
// false, and the WebSocketMessage hooks run for it, so a hook can change or
// drop it as it can a received message. A hook that injects in answer to
// messages should skip those with Injected set, or it will answer its own.
//
// InjectToClient does not wait for any of that: it copies content, queues
// the message and returns, so it is safe to call from a hook. Injected
// messages reach their hooks, and then each peer, in the order they were
// injected. Where they fall among the messages the peers send is not
// defined. A message still queued when the connection starts to close is
// discarded: it is not recorded and no hook runs for it.
//
// It returns ErrWebSocketClosed once the connection has ended, and
// ErrWebSocketInjectQueueFull when too many injected messages are waiting.
func (wsData *WebSocketData) InjectToClient(msgType int, content []byte) error {
	return wsData.inject(msgType, content, true)
}

// InjectToServer sends the server a message that the client did not send.
// The message is recorded with FromClient true. In every other way it
// behaves as InjectToClient does.
func (wsData *WebSocketData) InjectToServer(msgType int, content []byte) error {
	return wsData.inject(msgType, content, false)
}

func (wsData *WebSocketData) inject(msgType int, content []byte, toClient bool) error {
	if msgType != websocket.TextMessage && msgType != websocket.BinaryMessage {
		return fmt.Errorf("cannot inject websocket message type %d: only text and binary messages", msgType)
	}
	wsData.mu.Lock()
	defer wsData.mu.Unlock()
	if wsData.injections == nil {
		return ErrWebSocketClosed
	}
	// Only inject adds to the queue, and it does so holding mu, so the room
	// seen here is still there for the send below. Checking first saves
	// copying content that would be thrown away.
	if len(wsData.injections) == cap(wsData.injections) {
		return ErrWebSocketInjectQueueFull
	}
	wsData.injections <- webSocketInjection{msgType: msgType, content: append([]byte(nil), content...), toClient: toClient}
	return nil
}

// closeInjections makes later injections fail and discards the queued ones.
func (wsData *WebSocketData) closeInjections() {
	wsData.mu.Lock()
	defer wsData.mu.Unlock()
	wsData.injections = nil
}

// pendingInjections returns the queue the relay takes injected messages
// from.
func (wsData *WebSocketData) pendingInjections() <-chan webSocketInjection {
	wsData.mu.Lock()
	defer wsData.mu.Unlock()
	return wsData.injections
}

// SSEEvent represents a single Server-Sent Event
type SSEEvent struct {
	ID      string    `json:"id,omitempty"`      // event id
	Event   string    `json:"event,omitempty"`   // event type (default: "message")
	Data    string    `json:"data"`              // event data
	Retry   int       `json:"retry,omitempty"`   // retry interval in milliseconds
	Raw     string    `json:"raw"`               // raw event text
	Time    time.Time `json:"timestamp"`         // when this event was received
}

// SSEData holds all SSE events for a flow
type SSEData struct {
	Events []*SSEEvent

	mu sync.Mutex
}

func newSSEData() *SSEData {
	return &SSEData{
		Events: make([]*SSEEvent, 0),
	}
}

func (sseData *SSEData) addEvent(event *SSEEvent) {
	sseData.mu.Lock()
	defer sseData.mu.Unlock()
	sseData.Events = append(sseData.Events, event)
}

