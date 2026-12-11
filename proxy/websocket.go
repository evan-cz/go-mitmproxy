package proxy

import (
	"bufio"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	log "github.com/sirupsen/logrus"
)

// wsHopHeaders are RFC 2616's hop-by-hop fields, the same list
// net/http/httputil.ReverseProxy removes, plus the WebSocket handshake values
// scoped to one hop. RFC 9110 no longer lists Trailer, but a relayed refusal
// carries no trailers, so announcing them would be wrong anyway.
//
// The proxy runs separate handshakes with the client and the origin, so the
// handshake values describe one of them only. Sec-WebSocket-Version in
// particular: the Dialer always offers 13, so a version list in a refusal
// answers the proxy's offer, and a client that retried with it would still
// reach the origin as 13.
var wsHopHeaders = map[string]struct{}{
	"Upgrade":                  {},
	"Connection":               {},
	"Keep-Alive":               {},
	"Proxy-Connection":         {},
	"Proxy-Authenticate":       {},
	"Proxy-Authorization":      {},
	"Te":                       {},
	"Trailer":                  {},
	"Transfer-Encoding":        {},
	"Sec-Websocket-Key":        {},
	"Sec-Websocket-Version":    {},
	"Sec-Websocket-Extensions": {},
}

func cloneHeaderWithoutWSHopHeaders(h http.Header, exclude ...string) http.Header {
	excluded := make(map[string]struct{})
	for _, name := range exclude {
		excluded[http.CanonicalHeaderKey(name)] = struct{}{}
	}
	for _, value := range h.Values("Connection") {
		for _, token := range strings.Split(value, ",") {
			excluded[http.CanonicalHeaderKey(strings.TrimSpace(token))] = struct{}{}
		}
	}
	out := make(http.Header, len(h))
	for k, vals := range h {
		if _, skip := wsHopHeaders[http.CanonicalHeaderKey(k)]; skip {
			continue
		}
		if _, skip := excluded[http.CanonicalHeaderKey(k)]; skip {
			continue
		}
		if strings.EqualFold(k, "Host") {
			continue
		}
		cloned := make([]string, len(vals))
		copy(cloned, vals)
		out[k] = cloned
	}
	return out
}

type webSocketHandler struct {
	proxy *Proxy
}

func newWebSocketHandler(proxy *Proxy) *webSocketHandler {
	return &webSocketHandler{proxy: proxy}
}

// connResponseWriter 自定义 ResponseWriter，包装 net.Conn
// 用于让 websocket.Upgrader 能够升级连接
type connResponseWriter struct {
	conn        net.Conn
	header      http.Header
	statusCode  int
	wroteHeader bool
}

func newConnResponseWriter(conn net.Conn) *connResponseWriter {
	return &connResponseWriter{
		conn:   conn,
		header: make(http.Header),
	}
}

func (w *connResponseWriter) Header() http.Header {
	return w.header
}

func (w *connResponseWriter) Write(data []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	return w.conn.Write(data)
}

func (w *connResponseWriter) WriteHeader(statusCode int) {
	w.wroteHeader = true
	w.statusCode = statusCode
}

// Hijack 劫持连接，返回底层的 net.Conn 和 bufio.ReadWriter
// websocket.Upgrader.Upgrade() 需要调用这个方法
func (w *connResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	buf := bufio.NewReadWriter(bufio.NewReader(w.conn), bufio.NewWriter(w.conn))
	return w.conn, buf, nil
}

// handle 处理 WebSocket 连接
// serverConn: 与服务器的连接（已经建立 TCP 连接）
// clientConn: 与客户端的连接（已经完成 CONNECT，客户端发送了 WebSocket 握手请求）
func (h *webSocketHandler) handle(serverConn, clientConn net.Conn, f *Flow) error {
	// 步骤 1: 读取客户端握手请求
	buf := bufio.NewReader(clientConn)
	clientReq, err := http.ReadRequest(buf)
	if err != nil {
		log.Errorf("Failed to read client handshake: %v", err)
		return err
	}

	log.Debugf("Client WebSocket handshake: %s %s", clientReq.Method, clientReq.URL.Path)

	// 步骤 2: 使用 Dialer 连接到服务器
	dialer := &websocket.Dialer{
		NetDial: func(network, addr string) (net.Conn, error) {
			return serverConn, nil
		},
		// 使用已有的连接，不需要重新拨号
		HandshakeTimeout: 0,
	}

	serverURL := "ws://" + clientReq.Host + clientReq.URL.RequestURI()
	log.Debugf("Connecting to server: %s", serverURL)

	// Dialer 会自动添加所有必需的 WebSocket 握手头
	serverWS, _, err := dialer.Dial(serverURL, cloneHeaderWithoutWSHopHeaders(clientReq.Header))
	if err != nil {
		log.Errorf("Failed to dial server: %v", err)
		return err
	}
	defer serverWS.Close()

	log.Debugf("Server WebSocket connected, subprotocol: %s", serverWS.Subprotocol())

	// 步骤 3: 使用 Upgrader 升级客户端连接
	respWriter := newConnResponseWriter(clientConn)

	upgrader := &websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin: func(r *http.Request) bool {
			return true // 代理模式下总是允许
		},
	}

	var clientResHeader http.Header
	if subprotocol := serverWS.Subprotocol(); subprotocol != "" {
		clientResHeader = http.Header{"Sec-Websocket-Protocol": {subprotocol}}
	}
	clientWS, err := upgrader.Upgrade(respWriter, clientReq, clientResHeader)
	if err != nil {
		log.Errorf("Failed to upgrade client connection: %v", err)
		return err
	}
	defer clientWS.Close()

	log.Debugf("Client WebSocket upgraded successfully")

	wsData := newWebSocketData()
	f.WebSocket = wsData

	for _, addon := range h.proxy.Addons {
		addon.WebSocketStart(f)
	}

	// 步骤 4: 双向转发消息
	return h.forwardMessages(clientWS, serverWS, f)
}

// webSocketEndWait is how long forwardMessages waits for the second
// direction of a connection to stop, after the first one has, before it
// closes both connections and runs WebSocketEnd anyway. A variable so tests
// can shorten it.
var webSocketEndWait = 5 * time.Second

// processMessage records a message, received or injected, and runs the
// WebSocketMessage hooks for it, in addon order. A hook can change the
// recorded message's Content or set Dropped. It returns the content to
// forward and whether the message was dropped, as the last hook left them.
//
// The caller must hold hookMu, so a hook changing a message never races a
// hook for another message reading it.
func (h *webSocketHandler) processMessage(f *Flow, msgType int, msg []byte, fromClient, injected bool) (content []byte, dropped bool) {
	wsMsg := f.WebSocket.addMessage(msgType, msg, fromClient, injected)
	for _, addon := range h.proxy.Addons {
		addon.WebSocketMessage(f)
	}
	return wsMsg.Content, wsMsg.Dropped
}

// forwardMessages 双向转发 WebSocket 消息
func (h *webSocketHandler) forwardMessages(clientWS, serverWS *websocket.Conn, f *Flow) error {
	defer func() {
		for _, addon := range h.proxy.Addons {
			addon.WebSocketEnd(f)
		}
	}()

	// hookMu makes the two directions and the injector take turns recording
	// a message and running its hooks, so a hook always sees its own message
	// as the last one in f.WebSocket.Messages. Network reads and writes stay
	// outside it.
	var hookMu sync.Mutex

	// A connection allows one writer at a time, and the injector writes to
	// both connections alongside the two directions.
	var clientWriteMu, serverWriteMu sync.Mutex
	writeClient := func(msgType int, content []byte) error {
		clientWriteMu.Lock()
		defer clientWriteMu.Unlock()
		return clientWS.WriteMessage(msgType, content)
	}
	writeServer := func(msgType int, content []byte) error {
		serverWriteMu.Lock()
		defer serverWriteMu.Unlock()
		return serverWS.WriteMessage(msgType, content)
	}

	// The injector sends the messages addons inject, one at a time, in the
	// order they were injected. It stops when the connection starts to
	// close, leaving the messages still queued unrecorded.
	injections := f.WebSocket.pendingInjections()
	stopInjector := make(chan struct{})
	injectorDone := make(chan struct{})
	go func() {
		defer close(injectorDone)
		for {
			var injection webSocketInjection
			select {
			case <-stopInjector:
				return
			case injection = <-injections:
			}

			hookMu.Lock()
			// The select may take a message although the injector has
			// been told to stop, so check again before recording it.
			select {
			case <-stopInjector:
				hookMu.Unlock()
				return
			default:
			}
			content, dropped := h.processMessage(f, injection.msgType, injection.content, !injection.toClient, true)
			hookMu.Unlock()
			if dropped {
				continue
			}

			peer, write := serverWS, writeServer
			if injection.toClient {
				peer, write = clientWS, writeClient
			}
			if err := write(injection.msgType, content); err != nil {
				// Nothing more can be written to this peer. Close its
				// connection, so that the direction reading from it
				// stops and the relay ends.
				log.Debugf("WebSocket inject: Write error: %v", err)
				peer.Close()
				return
			}
		}
	}()

	errChan := make(chan error, 2)

	// 客户端 -> 服务器
	go func() {
		defer func() {
			// 优雅关闭服务器连接
			writeServer(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			serverWS.Close()
		}()

		for {
			msgType, msg, err := clientWS.ReadMessage()
			if err != nil {
				// 判断是否是正常的关闭
				if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					errChan <- nil // 正常关闭，不返回错误
					return
				}
				errChan <- err
				return
			}

			hookMu.Lock()
			content, dropped := h.processMessage(f, msgType, msg, true, false)
			hookMu.Unlock()
			if dropped {
				continue
			}
			if err := writeServer(msgType, content); err != nil {
				log.Errorf("Client -> Server: Write error: %v", err)
				errChan <- err
				return
			}
		}
	}()

	// 服务器 -> 客户端
	go func() {
		defer func() {
			// 优雅关闭客户端连接
			writeClient(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			clientWS.Close()
		}()

		for {
			msgType, msg, err := serverWS.ReadMessage()
			if err != nil {
				// 判断是否是正常的关闭
				if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
					errChan <- nil // 正常关闭，不返回错误
					return
				}
				errChan <- err
				return
			}

			hookMu.Lock()
			content, dropped := h.processMessage(f, msgType, msg, false, false)
			hookMu.Unlock()
			if dropped {
				continue
			}
			if err := writeClient(msgType, content); err != nil {
				log.Errorf("Server -> Client: Write error: %v", err)
				errChan <- err
				return
			}
		}
	}()

	// 等待任一方向出错或关闭
	err := <-errChan

	// The connection is closing, so tell the injector to stop after the
	// message it is on, and refuse new injections.
	close(stopInjector)
	f.WebSocket.closeInjections()

	// Wait for the other direction to stop too, so that WebSocketEnd sees
	// every message that will ever be recorded. Stopping one direction
	// closes the other direction's source, so this is normally quick. If
	// the other direction is stuck, for example writing to a peer that has
	// stopped reading, close both connections to unblock it.
	select {
	case <-errChan:
	case <-time.After(webSocketEndWait):
		clientWS.Close()
		serverWS.Close()
		<-errChan
	}

	// Wait for the injector too, for the same reason. If the message it is
	// on is stuck in a write, close both connections to unblock it.
	select {
	case <-injectorDone:
	case <-time.After(webSocketEndWait):
		clientWS.Close()
		serverWS.Close()
		<-injectorDone
	}

	// 如果是正常关闭（nil），返回 nil
	return err
}

func writeWSSRefusal(res http.ResponseWriter, upstream *http.Response) {
	body, err := io.ReadAll(upstream.Body)
	// Gorilla retains at most 1 KiB and discards the read error. An unknown
	// length cannot distinguish a complete body from a truncated diagnostic.
	complete := err == nil && upstream.ContentLength == int64(len(body))
	status := upstream.StatusCode
	if status < http.StatusOK {
		http.Error(res, http.StatusText(http.StatusBadGateway), http.StatusBadGateway)
		return
	}
	excluded := []string{"Content-Length"}
	if !complete {
		excluded = append(excluded,
			"Content-Type", "Content-Encoding", "Content-Language", "Content-Location",
			"Content-Disposition", "Content-Range", "Accept-Ranges", "ETag", "Last-Modified",
			"Content-MD5", "Digest", "Content-Digest", "Repr-Digest", "Signature", "Signature-Input")
	}
	for key, values := range cloneHeaderWithoutWSHopHeaders(upstream.Header, excluded...) {
		res.Header()[key] = values
	}
	if !complete {
		// A success status would vouch for a body the proxy cannot deliver.
		if status < http.StatusMultipleChoices {
			status = http.StatusBadGateway
		}
		res.Header().Set("Cache-Control", "no-store")
		http.Error(res, "WebSocket upgrade refused by upstream (response body unavailable)", status)
		return
	}
	res.WriteHeader(status)
	_, _ = res.Write(body)
}

func (h *webSocketHandler) handleWSS(res http.ResponseWriter, req *http.Request) error {
	// 修复 WebSocket URL，确保包含完整的 scheme 和 host
	serverURL := "wss://" + req.Host + req.URL.RequestURI()
	log.Debugf("Connecting to WSS server: %s", serverURL)
	if parsedURL, err := url.Parse(serverURL); err == nil {
		req.URL = parsedURL
	}

	connCtx := req.Context().Value(connContextKey).(*ConnContext)

	// 步骤 1: 获取上游连接
	plainConn, err := h.proxy.getUpstreamConn(req.Context(), req)
	if err != nil {
		log.Errorf("Failed to get upstream connection: %v", err)
		http.Error(res, http.StatusText(http.StatusBadGateway), http.StatusBadGateway)
		return err
	}

	// 步骤 2: 创建并初始化 ServerConn
	serverConn := newServerConn()
	serverConn.Address = req.Host
	serverConn.Conn = &wrapServerConn{
		Conn:    plainConn,
		proxy:   h.proxy,
		connCtx: connCtx,
	}
	connCtx.ServerConn = serverConn

	// 步骤 3: 调用 addon 的 ServerConnected 回调
	for _, addon := range connCtx.proxy.Addons {
		addon.ServerConnected(connCtx)
	}

	// 步骤 4: 创建 Dialer，使用自定义 NetDial
	dialer := &websocket.Dialer{
		NetDial: func(network, addr string) (net.Conn, error) {
			return serverConn.Conn, nil
		},
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: h.proxy.Opts.SslInsecure,
		},
	}

	upstreamHeader := cloneHeaderWithoutWSHopHeaders(req.Header)
	serverWS, serverRes, err := dialer.Dial(serverURL, upstreamHeader)
	if err != nil {
		// connCtx.ServerConn now holds a connection the failed handshake has
		// used up, so the client must not send further requests on this one.
		res.Header().Set("Connection", "close")
		if serverRes != nil {
			log.Errorf("Failed to dial WSS server %s: %v (%s)", req.Host, err, serverRes.Status)
			defer serverRes.Body.Close()
			writeWSSRefusal(res, serverRes)
		} else {
			log.Errorf("Failed to dial WSS server %s: %v", req.Host, err)
			http.Error(res, http.StatusText(http.StatusBadGateway), http.StatusBadGateway)
		}
		return err
	}
	defer serverWS.Close()

	upgrader := &websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin: func(r *http.Request) bool {
			return true // 代理模式下总是允许
		},
	}

	// Confirm to the client the subprotocol the server chose, if any. A
	// browser fails the handshake when it offered subprotocols and the
	// response does not name the one in use.
	var clientResHeader http.Header
	if subprotocol := serverWS.Subprotocol(); subprotocol != "" {
		clientResHeader = http.Header{"Sec-Websocket-Protocol": {subprotocol}}
	}
	clientWS, err := upgrader.Upgrade(res, req, clientResHeader)
	if err != nil {
		log.Errorf("Failed to upgrade client connection: %v", err)
		return err
	}
	defer clientWS.Close()

	log.Debugf("Client WSS upgraded successfully")

	wsData := newWebSocketData()
	f := newFlow()
	f.Request = newRequest(req)
	f.ConnContext = connCtx
	f.WebSocket = wsData
	defer f.finish()

	for _, addon := range h.proxy.Addons {
		addon.WebSocketStart(f)
	}

	// 双向转发消息
	return h.forwardMessages(clientWS, serverWS, f)
}
