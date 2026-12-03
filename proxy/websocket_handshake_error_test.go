package proxy

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestWebSocketWSSProxyPreservesHandshakeRejection(t *testing.T) {
	const body = `{"error":"fixture credential rejected"}`
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Connection", "X-Connection-Only, Sec-WebSocket-Version")
		w.Header().Set("Sec-WebSocket-Version", "8")
		w.Header().Set("X-Connection-Only", "must not escape this hop")
		w.Header().Set("WWW-Authenticate", `Bearer realm="fixture"`)
		w.Header().Add("Set-Cookie", "first=expired; Max-Age=0")
		w.Header().Add("Set-Cookie", "second=expired; Max-Age=0")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, body)
	}))
	defer origin.Close()

	resp := websocketHandshakeResponse(t, origin.URL+"/ws")
	got, err := io.ReadAll(resp.Body)
	handleError(t, err)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("client status = %d, want upstream 401; body = %q", resp.StatusCode, got)
	}
	if string(got) != body {
		t.Errorf("client body = %q, want %q", got, body)
	}
	if got := resp.Header.Get("WWW-Authenticate"); got != `Bearer realm="fixture"` {
		t.Errorf("authentication challenge = %q", got)
	}
	if got := resp.Header.Values("Set-Cookie"); len(got) != 2 {
		t.Errorf("cookies = %q, want both upstream values", got)
	}
	for _, name := range []string{"X-Connection-Only", "Sec-WebSocket-Version"} {
		if got := resp.Header.Get(name); got != "" {
			t.Errorf("Connection-nominated header %s reached client: %q", name, got)
		}
	}
}

// TestWebSocketWSSProxyDropsRefusalVersion checks that the origin's
// Sec-WebSocket-Version list does not reach the client. The proxy runs its
// own handshake with the origin, always at version 13, so the origin's list
// answers that handshake; a client that retried with it would still reach the
// origin as 13 and be refused again.
func TestWebSocketWSSProxyDropsRefusalVersion(t *testing.T) {
	const body = "unsupported websocket version"
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Sec-WebSocket-Version"); got != "13" {
			t.Errorf("origin request version = %q, want 13", got)
		}
		if got := r.Header.Get("Sec-WebSocket-Key"); got == "" || got == "dGhlIHNhbXBsZSBub25jZQ==" {
			t.Error("origin request must have a freshly generated WebSocket key")
		}
		if got := r.Header.Get("Upgrade"); got != "websocket" {
			t.Errorf("origin request upgrade = %q, want websocket", got)
		}
		if got := r.Header.Get("Proxy-Authorization"); got != "" {
			t.Errorf("proxy credentials reached the origin: %q", got)
		}
		w.Header().Set("Upgrade", "websocket")
		w.Header().Set("Sec-WebSocket-Version", "8")
		w.WriteHeader(http.StatusUpgradeRequired)
		_, _ = io.WriteString(w, body)
	}))
	defer origin.Close()

	resp := websocketHandshakeResponse(t, origin.URL+"/ws")
	got, err := io.ReadAll(resp.Body)
	handleError(t, err)
	if resp.StatusCode != http.StatusUpgradeRequired || string(got) != body {
		t.Fatalf("client status = %d, body = %q, want 426 with %q", resp.StatusCode, got, body)
	}
	if got := resp.Header.Values("Sec-WebSocket-Version"); len(got) != 0 {
		t.Errorf("origin's version list reached the client: %q", got)
	}
	if got := resp.Header.Get("Upgrade"); got != "" {
		t.Errorf("hop-specific Upgrade header reached client: %q", got)
	}
}

func TestWebSocketWSSProxyReportsUnavailableHandshake(t *testing.T) {
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		_ = conn.Close()
	}))
	defer origin.Close()
	resp := websocketHandshakeResponse(t, origin.URL+"/ws")
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("client status = %d, want 502 for an upstream without an HTTP response", resp.StatusCode)
	}
}

func TestWebSocketWSSProxyRejectsInvalidUpgrade(t *testing.T) {
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, buf, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = fmt.Fprint(buf, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: invalid\r\n\r\n")
		_ = buf.Flush()
	}))
	defer origin.Close()
	resp := websocketHandshakeResponse(t, origin.URL+"/ws")
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("client status = %d, want 502 for an invalid upstream upgrade", resp.StatusCode)
	}
}

func TestWebSocketWSSProxyRelaysCoherentRefusalRepresentation(t *testing.T) {
	for _, test := range []struct {
		name     string
		size     int
		chunked  bool
		complete bool
		status   int
	}{
		{name: "complete gzip", size: 32, complete: true},
		{name: "truncated gzip with known length", size: 4096},
		{name: "unspecified length at retention cap", size: 4096, chunked: true},
		{name: "incomplete success becomes gateway error", size: 4096, chunked: true, status: http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			plain := make([]byte, test.size)
			_, err := rand.New(rand.NewSource(7)).Read(plain)
			handleError(t, err)
			var compressed bytes.Buffer
			gzipWriter := gzip.NewWriter(&compressed)
			_, err = gzipWriter.Write(plain)
			handleError(t, err)
			handleError(t, gzipWriter.Close())
			wire := compressed.Bytes()
			sum := sha256.Sum256(wire)
			representation := map[string]string{
				"Content-Type":     "application/octet-stream",
				"Content-Encoding": "gzip",
				"Content-Digest":   "sha-256=:" + base64.StdEncoding.EncodeToString(sum[:]) + ":",
				"Repr-Digest":      "sha-256=:" + base64.StdEncoding.EncodeToString(sum[:]) + ":",
				"Content-Language": "en",
				"Content-Location": "/diagnostic",
				"ETag":             `"origin"`,
				"Last-Modified":    "Wed, 02 Dec 2026 00:00:00 GMT",
				"Accept-Ranges":    "bytes",
			}

			origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for key, value := range representation {
					w.Header().Set(key, value)
				}
				w.Header().Set("Connection", "X-Connection-Only")
				w.Header().Set("X-Connection-Only", "must not escape this hop")
				w.Header().Set("Sec-WebSocket-Version", "8")
				w.Header().Set("WWW-Authenticate", `Bearer realm="fixture"`)
				w.Header().Add("Set-Cookie", "first=expired; Max-Age=0")
				w.Header().Add("Set-Cookie", "second=expired; Max-Age=0")
				if !test.chunked {
					w.Header().Set("Content-Length", fmt.Sprint(len(wire)))
				}
				status := http.StatusUpgradeRequired
				if test.status != 0 {
					status = test.status
				}
				w.WriteHeader(status)
				if test.chunked {
					if err := http.NewResponseController(w).Flush(); err != nil {
						t.Error(err)
						return
					}
				}
				_, _ = w.Write(wire)
			}))
			defer origin.Close()

			resp := websocketHandshakeResponse(t, origin.URL+"/ws")
			body, err := io.ReadAll(resp.Body)
			handleError(t, err)
			wantStatus := http.StatusUpgradeRequired
			if test.status != 0 {
				wantStatus = http.StatusBadGateway
			}
			if resp.StatusCode != wantStatus {
				t.Fatalf("client status = %d, want %d", resp.StatusCode, wantStatus)
			}
			for key, want := range map[string]string{
				"Sec-WebSocket-Version": "",
				"WWW-Authenticate":      `Bearer realm="fixture"`,
			} {
				if got := resp.Header.Get(key); got != want {
					t.Errorf("%s = %q, want %q", key, got, want)
				}
			}
			if cookies := resp.Header.Values("Set-Cookie"); len(cookies) != 2 || cookies[0] != "first=expired; Max-Age=0" || cookies[1] != "second=expired; Max-Age=0" {
				t.Errorf("cookies = %q, want both upstream values in order", cookies)
			}
			if got := resp.Header.Get("X-Connection-Only"); got != "" {
				t.Errorf("Connection-nominated header reached client: %q", got)
			}
			if resp.ContentLength != int64(len(body)) {
				t.Errorf("Content-Length = %d, read %d bytes", resp.ContentLength, len(body))
			}
			if test.complete {
				if !bytes.Equal(body, wire) {
					t.Fatalf("complete diagnostic changed: read %d bytes, want original %d", len(body), len(wire))
				}
				for key, want := range representation {
					if got := resp.Header.Get(key); got != want {
						t.Errorf("%s = %q, want %q", key, got, want)
					}
				}
				return
			}
			if got := resp.Header.Get("Content-Type"); got != "text/plain; charset=utf-8" {
				t.Errorf("replacement Content-Type = %q, want text/plain; charset=utf-8", got)
			}
			if len(body) == 0 || len(body) >= 1024 || !strings.Contains(string(body), "upstream") {
				t.Errorf("read %d bytes, want a short proxy diagnostic about the upstream response", len(body))
			}
			for key := range representation {
				if key != "Content-Type" && resp.Header.Get(key) != "" {
					t.Errorf("origin representation header %s reached client after body replacement", key)
				}
			}
		})
	}
}

func TestWebSocketWSSProxyRejectsUnreachableLazyHandshake(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	handleError(t, err)
	target := listener.Addr().String()
	handleError(t, listener.Close())
	resp := websocketHandshakeResponse(t, "https://"+target+"/ws", NewUpstreamCertAddon(false))
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("inner HTTPS handshake status = %d, want 502 for an unreachable upstream", resp.StatusCode)
	}
}

func websocketHandshakeResponse(t *testing.T, target string, addons ...Addon) *http.Response {
	t.Helper()
	client := earlyAnswerClient(t, startEarlyAnswerProxy(t, 0, addons...), false)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	handleError(t, err)
	req.Header.Set("Accept-Encoding", "gzip") // Keep the response bytes as sent on the wire.
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Sec-WebSocket-Version", "13")
	req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==") // RFC 6455 sample nonce. gitleaks:allow
	req.Header.Set("Proxy-Authorization", "fixture-proxy-credential")
	resp, err := client.Do(req)
	handleError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// TestWebSocketWSSRefusalKeepsConnectionUsable sends a refused upgrade and
// then a plain request on the same client TLS connection, as a client that
// keeps the connection alive after a 401 would.
func TestWebSocketWSSRefusalKeepsConnectionUsable(t *testing.T) {
	for _, upstreamCert := range []bool{true, false} {
		t.Run(fmt.Sprintf("upstream_cert=%t", upstreamCert), func(t *testing.T) {
			origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Upgrade") != "" {
					http.Error(w, "credential rejected", http.StatusUnauthorized)
					return
				}
				_, _ = io.WriteString(w, "plain ok")
			}))
			defer origin.Close()
			target := strings.TrimPrefix(origin.URL, "https://")

			proxyURL := startEarlyAnswerProxy(t, 0, NewUpstreamCertAddon(upstreamCert))
			raw, err := net.DialTimeout("tcp", proxyURL.Host, time.Second)
			handleError(t, err)
			defer raw.Close()
			handleError(t, raw.SetDeadline(time.Now().Add(5*time.Second)))
			_, err = fmt.Fprintf(raw, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target)
			handleError(t, err)
			tunnel, err := http.ReadResponse(bufio.NewReader(raw), &http.Request{Method: http.MethodConnect})
			handleError(t, err)
			if tunnel.StatusCode != http.StatusOK {
				t.Fatalf("CONNECT status = %d", tunnel.StatusCode)
			}
			conn := tls.Client(raw, &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"http/1.1"}})
			reader := bufio.NewReader(conn)

			_, err = fmt.Fprintf(conn, "GET /ws HTTP/1.1\r\nHost: %s\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+
				"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n", target) // RFC 6455 sample nonce. gitleaks:allow
			handleError(t, err)
			refused, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
			handleError(t, err)
			_, _ = io.Copy(io.Discard, refused.Body)
			_ = refused.Body.Close()
			if refused.StatusCode != http.StatusUnauthorized {
				t.Fatalf("upgrade status = %d, want 401", refused.StatusCode)
			}
			if refused.Close {
				return // The proxy told the client not to reuse this connection.
			}

			_, err = fmt.Fprintf(conn, "GET /plain HTTP/1.1\r\nHost: %s\r\n\r\n", target)
			handleError(t, err)
			next, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
			if err != nil {
				t.Fatalf("refusal kept the connection open (Close=false), but the next request on it failed: %v", err)
			}
			defer next.Body.Close()
			body, err := io.ReadAll(next.Body)
			handleError(t, err)
			if next.StatusCode != http.StatusOK || string(body) != "plain ok" {
				t.Fatalf("next request on kept-alive connection: status %d, body %q", next.StatusCode, body)
			}
		})
	}
}
