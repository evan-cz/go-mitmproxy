package proxy

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// Connection and Upgrade are comma-separated token lists (RFC 9110,
// sections 7.6.1 and 7.8), and RFC 6455, section 4.1 only requires them to
// include "Upgrade" and "websocket". Firefox sent "keep-alive, Upgrade"
// until Mozilla bug 1998130. The proxy must recognise the upgrade whatever
// other tokens come with it.
// gorilla's Dialer always sends "Connection: Upgrade", so this test writes the
// handshake by hand.
func TestWebSocketProxyAcceptsConnectionTokenList(t *testing.T) {
	cases := []struct {
		name   string
		addr   string
		tls    bool
		server func(t *testing.T) (host string, closeFn func())
	}{
		{
			name: "ws",
			addr: "127.0.0.1:29112",
			server: func(t *testing.T) (string, func()) {
				s := testWebSocketServer(t, testEchoWebSocketHandler(t))
				return strings.TrimPrefix(s.URL, "http://"), s.Close
			},
		},
		{
			name: "wss",
			addr: "127.0.0.1:29113",
			tls:  true,
			server: func(t *testing.T) (string, func()) {
				s := testTLSWebSocketServer(t, testEchoWebSocketHandler(t))
				return s.Addr(), s.Close
			},
		},
	}

	headers := []struct{ name, connection, upgrade string }{
		{"connection_list", "keep-alive, Upgrade", "websocket"},
		{"upgrade_list", "Upgrade", "foo, websocket"},
	}

	for _, tc := range cases {
		for _, hdr := range headers {
			t.Run(tc.name+"/"+hdr.name, func(t *testing.T) {
				host, closeServer := tc.server(t)
				defer closeServer()

				proxy, err := NewProxy(&Options{Addr: tc.addr, SslInsecure: true})
				if err != nil {
					t.Fatalf("create proxy: %v", err)
				}
				go proxy.Start()
				defer proxy.Close()
				time.Sleep(100 * time.Millisecond)

				raw, err := net.DialTimeout("tcp", tc.addr, 5*time.Second)
				if err != nil {
					t.Fatalf("dial proxy: %v", err)
				}
				defer raw.Close()
				_ = raw.SetDeadline(time.Now().Add(5 * time.Second))

				if _, err := io.WriteString(raw, "CONNECT "+host+" HTTP/1.1\r\nHost: "+host+"\r\n\r\n"); err != nil {
					t.Fatalf("write CONNECT: %v", err)
				}
				br := bufio.NewReader(raw)
				resp, err := http.ReadResponse(br, nil)
				if err != nil {
					t.Fatalf("read CONNECT response: %v", err)
				}
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("CONNECT status %s", resp.Status)
				}

				var conn net.Conn = &bufferedConn{Conn: raw, r: br}
				if tc.tls {
					tlsConn := tls.Client(conn, &tls.Config{InsecureSkipVerify: true, ServerName: "localhost"})
					if err := tlsConn.Handshake(); err != nil {
						t.Fatalf("TLS handshake: %v", err)
					}
					conn = tlsConn
				}

				handshake := "GET /ws HTTP/1.1\r\n" +
					"Host: " + host + "\r\n" +
					"Connection: " + hdr.connection + "\r\n" +
					"Upgrade: " + hdr.upgrade + "\r\n" +
					"Sec-WebSocket-Version: 13\r\n" +
					"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n" // RFC 6455 sample nonce. gitleaks:allow
				if _, err := io.WriteString(conn, handshake); err != nil {
					t.Fatalf("write handshake: %v", err)
				}
				cr := bufio.NewReader(conn)
				resp, err = http.ReadResponse(cr, nil)
				if err != nil {
					t.Fatalf("read handshake response: %v", err)
				}
				if resp.StatusCode != http.StatusSwitchingProtocols {
					t.Fatalf("handshake status %s, want 101", resp.Status)
				}
				// The accept value for the sample key in RFC 6455, section 1.3.
				if got, want := resp.Header.Get("Sec-WebSocket-Accept"), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="; got != want {
					t.Fatalf("Sec-WebSocket-Accept %q, want %q", got, want)
				}

				// One masked text frame carrying "ping"; the echo comes back unmasked.
				mask := []byte{1, 2, 3, 4}
				frame := []byte{0x81, 0x80 | 4}
				frame = append(frame, mask...)
				for i, b := range []byte("ping") {
					frame = append(frame, b^mask[i%4])
				}
				if _, err := conn.Write(frame); err != nil {
					t.Fatalf("write frame: %v", err)
				}
				echo := make([]byte, 6)
				if _, err := io.ReadFull(cr, echo); err != nil {
					t.Fatalf("read echo: %v", err)
				}
				if want := []byte{0x81, 4, 'p', 'i', 'n', 'g'}; !bytes.Equal(echo, want) {
					t.Fatalf("echo frame %x, want %x", echo, want)
				}
			})
		}
	}
}

// bufferedConn reads through r so that bytes bufio has already pulled off the
// connection are not lost.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) { return c.r.Read(p) }
