package proxy

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWebSocketWSProxyPreservesHeaders(t *testing.T) {
	for _, upstreamCert := range []bool{true, false} {
		t.Run(fmt.Sprintf("upstream_cert=%t", upstreamCert), func(t *testing.T) {
			seen := make(chan http.Header, 1)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				seen <- r.Header.Clone()
				upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer conn.Close()
				kind, body, err := conn.ReadMessage()
				if err == nil {
					_ = conn.WriteMessage(kind, body)
				}
			}))
			defer upstream.Close()
			proxyURL := startEarlyAnswerProxy(t, 0, NewUpstreamCertAddon(upstreamCert))
			dialer := websocket.Dialer{Proxy: http.ProxyURL(proxyURL), HandshakeTimeout: 5 * time.Second}
			headers := http.Header{
				"Cookie":        {"session=test-session"},
				"Origin":        {"https://client.example"},
				"Authorization": {"Bearer test-token"},
				"X-Application": {"test-application"},
			}
			conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(upstream.URL, "http")+"/ws", headers)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			got := <-seen
			for name, values := range headers {
				if got.Get(name) != values[0] {
					t.Errorf("upstream %s = %q, want %q", name, got.Get(name), values[0])
				}
			}
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
				t.Fatal(err)
			}
			if _, body, err := conn.ReadMessage(); err != nil || string(body) != "ping" {
				t.Fatalf("echo: %q, %v", body, err)
			}
		})
	}
}

func TestWebSocketWSProxyForwardsSubprotocol(t *testing.T) {
	for _, upstreamCert := range []bool{true, false} {
		for _, selected := range []string{"chat.v2", ""} {
			t.Run(fmt.Sprintf("upstream_cert=%t/selected=%s", upstreamCert, selected), func(t *testing.T) {
				seen := make(chan string, 1)
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					seen <- r.Header.Get("Sec-Websocket-Protocol")
					upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
					if selected != "" {
						upgrader.Subprotocols = []string{selected}
					}
					conn, err := upgrader.Upgrade(w, r, nil)
					if err != nil {
						return
					}
					defer conn.Close()
					kind, body, err := conn.ReadMessage()
					if err == nil {
						_ = conn.WriteMessage(kind, body)
					}
				}))
				defer upstream.Close()
				dialer := websocket.Dialer{Proxy: http.ProxyURL(startEarlyAnswerProxy(t, 0, NewUpstreamCertAddon(upstreamCert))), HandshakeTimeout: 5 * time.Second, Subprotocols: []string{"chat.v1", "chat.v2"}}
				conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(upstream.URL, "http")+"/ws", nil)
				if err != nil {
					t.Fatal(err)
				}
				defer conn.Close()
				if got := <-seen; got != "chat.v1, chat.v2" {
					t.Errorf("upstream offer = %q", got)
				}
				if got := conn.Subprotocol(); got != selected {
					t.Errorf("client subprotocol = %q, want %q", got, selected)
				}
				_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
					t.Fatal(err)
				}
				if _, body, err := conn.ReadMessage(); err != nil || string(body) != "ping" {
					t.Fatalf("echo: %q, %v", body, err)
				}
			})
		}
	}
}

func TestWebSocketWSProxyRegeneratesHandshakeHeaders(t *testing.T) {
	const clientKey = "dGhlIHNhbXBsZSBub25jZQ=="        // RFC 6455 sample nonce. gitleaks:allow
	const clientAccept = "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" // Its accept value, RFC 6455 section 1.3. gitleaks:allow
	for _, upstreamCert := range []bool{true, false} {
		t.Run(fmt.Sprintf("upstream_cert=%t", upstreamCert), func(t *testing.T) {
			seen := make(chan http.Header, 1)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				seen <- r.Header.Clone()
				upgrader := websocket.Upgrader{}
				conn, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					t.Errorf("upstream upgrade: %v", err)
					return
				}
				_ = conn.Close()
			}))
			defer upstream.Close()

			proxyURL := startEarlyAnswerProxy(t, 0, NewUpstreamCertAddon(upstreamCert))
			conn, err := net.DialTimeout("tcp", proxyURL.Host, time.Second)
			handleError(t, err)
			defer conn.Close()
			handleError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
			reader := bufio.NewReader(conn)
			target := strings.TrimPrefix(upstream.URL, "http://")
			_, err = fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target)
			handleError(t, err)
			tunnel, err := http.ReadResponse(reader, &http.Request{Method: http.MethodConnect})
			handleError(t, err)
			defer tunnel.Body.Close()
			if tunnel.StatusCode != http.StatusOK {
				t.Fatalf("CONNECT status = %d, want 200", tunnel.StatusCode)
			}

			_, err = fmt.Fprintf(conn, "GET /ws HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\n"+
				"Connection: upgrade, X-Connection-Only\r\nConnection: X-Second-Connection-Only\r\n"+
				"X-Connection-Only: first\r\nX-Second-Connection-Only: second\r\n"+
				"Keep-Alive: timeout=10\r\nProxy-Connection: keep-alive\r\nProxy-Authorization: test-only\r\n"+
				"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n", target, clientKey)
			handleError(t, err)
			result, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
			handleError(t, err)
			defer result.Body.Close()
			if result.StatusCode != http.StatusSwitchingProtocols || result.Header.Get("Sec-WebSocket-Accept") != clientAccept {
				t.Fatalf("invalid client-hop upgrade: status %d, accept %q", result.StatusCode, result.Header.Get("Sec-WebSocket-Accept"))
			}
			got := <-seen
			for _, name := range []string{"X-Connection-Only", "X-Second-Connection-Only", "Keep-Alive", "Proxy-Connection", "Proxy-Authorization", "Sec-WebSocket-Extensions"} {
				if len(got.Values(name)) != 0 {
					t.Errorf("client-hop %s reached upstream", name)
				}
			}
			if key := got.Get("Sec-WebSocket-Key"); key == "" || key == clientKey {
				t.Error("upstream handshake did not have its own WebSocket key")
			}
			for name, want := range map[string]string{"Upgrade": "websocket", "Connection": "Upgrade", "Sec-WebSocket-Version": "13"} {
				if values := got.Values(name); len(values) != 1 || !strings.EqualFold(values[0], want) {
					t.Errorf("upstream %s = %q, want a single %q", name, values, want)
				}
			}
		})
	}
}
