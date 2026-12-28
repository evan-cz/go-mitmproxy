package proxy

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// earlyRejectTransport stands in for an upstream that answers before it has
// read the whole request body and then closes the connection. Go's transport
// closes the upstream connection when writing the rest of the body fails,
// which can happen before RoundTrip returns the response; this transport
// does that first, so the proxy always sees the upstream close while the
// request is still in flight.
type earlyRejectTransport struct {
	upstream *wrapServerConn
}

func (t earlyRejectTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	t.upstream.Close()
	return &http.Response{
		StatusCode: http.StatusUnauthorized,
		Header:     http.Header{"Content-Length": {"6"}},
		Close:      true,
		Body:       io.NopCloser(strings.NewReader("denied")),
		Request:    r,
	}, nil
}

// tcpPair returns both ends of a loopback TCP connection.
func tcpPair(t *testing.T) (proxySide, clientSide *net.TCPConn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	s := <-accepted
	if s == nil {
		t.Fatal("accept failed")
	}
	t.Cleanup(func() { c.Close(); s.Close() })
	return s.(*net.TCPConn), c.(*net.TCPConn)
}

// When an upstream rejects a streamed upload early and closes its connection,
// the client is usually still sending the request body. The proxy must answer
// with "Connection: close" and let the HTTP server close the client connection
// after the response, as it does for any response that ends the connection.
// Closing or half-closing the client connection itself while the client is
// still writing makes the client's operating system reset the connection,
// and the client can lose the response it has not read yet.
func TestEarlyUpstreamRejectionLeavesClientConnectionOpen(t *testing.T) {
	for _, tc := range []struct {
		name string
		tls  bool
	}{{"http", false}, {"https", true}} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Proxy{Opts: &Options{StreamLargeBodies: 16}}
			proxySide, clientSide := tcpPair(t)
			clientConn := newWrapClientConn(proxySide, p)
			connCtx := newConnContext(clientConn, p)
			clientConn.connCtx = connCtx
			connCtx.ClientConn.Tls = tc.tls

			upstreamConn, upstreamPeer := net.Pipe()
			defer upstreamPeer.Close()
			upstream := &wrapServerConn{Conn: upstreamConn, proxy: p, connCtx: connCtx}
			connCtx.ServerConn = &ServerConn{Conn: upstream, client: &http.Client{Transport: earlyRejectTransport{upstream}}}

			// Longer than StreamLargeBodies, so the request is streamed.
			body := strings.Repeat("x", 64)
			req := httptest.NewRequest(http.MethodPost, "http://example.invalid/upload", strings.NewReader(body))
			req = req.WithContext(context.WithValue(req.Context(), connContextKey, connCtx))
			res := httptest.NewRecorder()

			(&attacker{proxy: p}).attack(res, req)

			if res.Code != http.StatusUnauthorized || res.Body.String() != "denied" {
				t.Fatalf("response = %d %q; want 401 \"denied\"", res.Code, res.Body.String())
			}
			if got := res.Header().Get("Connection"); got != "close" {
				t.Fatalf("Connection header = %q; want \"close\"", got)
			}

			// The client is still uploading. Its bytes must still reach the
			// proxy's side of the connection: a closed or read-shut socket
			// would return an error or EOF here instead.
			const more = "rest of the upload"
			if _, err := clientSide.Write([]byte(more)); err != nil {
				t.Fatalf("client write: %v", err)
			}
			buf := make([]byte, len(more))
			if _, err := io.ReadFull(proxySide, buf); err != nil {
				t.Fatalf("proxy stopped reading the client connection before the response was delivered: %v", err)
			}
		})
	}
}

// closeAtEOF is a response body that closes the upstream connection once it
// has been read to the end, as an upstream that drops the connection right
// after a streamed response does.
type closeAtEOF struct {
	io.Reader
	upstream *wrapServerConn
}

func (b closeAtEOF) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err == io.EOF {
		b.upstream.Close()
	}
	return n, err
}

func (b closeAtEOF) Close() error { return nil }

type closeAfterStreamTransport struct {
	upstream *wrapServerConn
}

func (t closeAfterStreamTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       closeAtEOF{strings.NewReader(strings.Repeat("y", 64)), t.upstream},
		Request:    r,
	}, nil
}

// When the upstream connection closes while a streamed response is being
// relayed, the response headers have already gone to the client without
// "Connection: close". Once the response is done, the proxy must stop taking
// requests on the client connection itself, or the client would send its next
// request on a connection whose upstream is gone. For HTTPS it closes the
// connection; for plain HTTP it shuts down reading, and the HTTP server closes
// the connection when its next read ends.
func TestUpstreamCloseDuringStreamedResponseEndsClientConnection(t *testing.T) {
	for _, tc := range []struct {
		name string
		tls  bool
	}{{"http", false}, {"https", true}} {
		t.Run(tc.name, func(t *testing.T) {
			p := &Proxy{Opts: &Options{StreamLargeBodies: 16}}
			proxySide, clientSide := tcpPair(t)
			clientConn := newWrapClientConn(proxySide, p)
			connCtx := newConnContext(clientConn, p)
			clientConn.connCtx = connCtx
			connCtx.ClientConn.Tls = tc.tls

			upstreamConn, upstreamPeer := net.Pipe()
			defer upstreamPeer.Close()
			upstream := &wrapServerConn{Conn: upstreamConn, proxy: p, connCtx: connCtx}
			connCtx.ServerConn = &ServerConn{Conn: upstream, client: &http.Client{Transport: closeAfterStreamTransport{upstream}}}

			req := httptest.NewRequest(http.MethodGet, "http://example.invalid/download", nil)
			req = req.WithContext(context.WithValue(req.Context(), connContextKey, connCtx))
			res := httptest.NewRecorder()

			(&attacker{proxy: p}).attack(res, req)

			if res.Code != http.StatusOK || res.Body.Len() != 64 {
				t.Fatalf("response = %d with %d bytes; want 200 with 64", res.Code, res.Body.Len())
			}
			// A next request from the client must not reach the proxy: a
			// closed or read-shut socket returns an error or EOF here.
			const next = "GET /next HTTP/1.1"
			if _, err := clientSide.Write([]byte(next)); err != nil {
				t.Fatalf("client write: %v", err)
			}
			if n, err := io.ReadFull(proxySide, make([]byte, len(next))); err == nil {
				t.Fatalf("proxy read %d bytes of the next request; want the client connection ended", n)
			}
		})
	}
}
