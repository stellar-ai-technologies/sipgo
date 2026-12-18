package sip

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

func TestTransportTimeoutDefaultDisabled(t *testing.T) {
	layer := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	t.Cleanup(func() { _ = layer.Close() })

	if layer.tcp.ReadTimeout != 0 || layer.tcp.WriteTimeout != 0 {
		t.Fatalf("default TCP timeouts = (%v, %v), want both disabled", layer.tcp.ReadTimeout, layer.tcp.WriteTimeout)
	}
	if layer.ws.ReadTimeout != 0 || layer.ws.WriteTimeout != 0 {
		t.Fatalf("default WS timeouts = (%v, %v), want both disabled", layer.ws.ReadTimeout, layer.ws.WriteTimeout)
	}
}

func TestTransportTimeoutConfig(t *testing.T) {
	tcp := &TransportTCP{ReadTimeout: time.Second, WriteTimeout: 2 * time.Second}
	tlsTCP := &TransportTCP{ReadTimeout: 3 * time.Second, WriteTimeout: 4 * time.Second}
	ws := &TransportWS{ReadTimeout: 5 * time.Second, WriteTimeout: 6 * time.Second}
	wssWS := &TransportWS{ReadTimeout: 7 * time.Second, WriteTimeout: 8 * time.Second}

	layer := NewTransportLayer(net.DefaultResolver, NewParser(), nil, WithTransportLayerTransports(TransportsConfig{
		TCP: tcp,
		TLS: &TransportTLS{TransportTCP: tlsTCP},
		WS:  ws,
		WSS: &TransportWSS{TransportWS: wssWS},
	}))
	t.Cleanup(func() { _ = layer.Close() })

	tests := []struct {
		name         string
		timeouts     func() (time.Duration, time.Duration)
		readTimeout  time.Duration
		writeTimeout time.Duration
	}{
		{"TCP", func() (time.Duration, time.Duration) {
			conn := layer.tcp.newConnection(nil, 0)
			return conn.readTimeout, conn.writeTimeout
		}, time.Second, 2 * time.Second},
		{"TLS", func() (time.Duration, time.Duration) {
			conn := layer.tls.newConnection(nil, 0)
			return conn.readTimeout, conn.writeTimeout
		}, 3 * time.Second, 4 * time.Second},
		{"WS", func() (time.Duration, time.Duration) {
			conn := layer.ws.newConnection(nil, 0, false)
			return conn.readTimeout, conn.writeTimeout
		}, 5 * time.Second, 6 * time.Second},
		{"WSS", func() (time.Duration, time.Duration) {
			conn := layer.wss.newConnection(nil, 0, false)
			return conn.readTimeout, conn.writeTimeout
		}, 7 * time.Second, 8 * time.Second},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			readTimeout, writeTimeout := test.timeouts()
			if readTimeout != test.readTimeout {
				t.Fatalf("read timeout = %v, want %v", readTimeout, test.readTimeout)
			}
			if writeTimeout != test.writeTimeout {
				t.Fatalf("write timeout = %v, want %v", writeTimeout, test.writeTimeout)
			}
		})
	}
}

func TestStreamConnectionReadTimeout(t *testing.T) {
	tests := []struct {
		name string
		new  func(net.Conn) interface{ Read([]byte) (int, error) }
	}{
		{
			name: "TCP",
			new: func(conn net.Conn) interface{ Read([]byte) (int, error) } {
				return (&TransportTCP{ReadTimeout: 25 * time.Millisecond}).newConnection(conn, 1)
			},
		},
		{
			name: "WS",
			new: func(conn net.Conn) interface{ Read([]byte) (int, error) } {
				return (&TransportWS{ReadTimeout: 25 * time.Millisecond}).newConnection(conn, 1, false)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			local, remote := net.Pipe()
			defer local.Close()
			defer remote.Close()

			done := make(chan error, 1)
			go func() {
				_, err := test.new(local).Read(make([]byte, TransportBufferReadSize))
				done <- err
			}()

			select {
			case err := <-done:
				requireDeadlineExceeded(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("read did not stop at its configured timeout")
			}
		})
	}
}

func TestStreamConnectionWriteTimeout(t *testing.T) {
	tests := []struct {
		name string
		new  func(net.Conn) interface{ Write([]byte) (int, error) }
	}{
		{
			name: "TCP",
			new: func(conn net.Conn) interface{ Write([]byte) (int, error) } {
				return (&TransportTCP{WriteTimeout: 25 * time.Millisecond}).newConnection(conn, 1)
			},
		},
		{
			name: "WS",
			new: func(conn net.Conn) interface{ Write([]byte) (int, error) } {
				return (&TransportWS{WriteTimeout: 25 * time.Millisecond}).newConnection(conn, 1, true)
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			local, remote := net.Pipe()
			defer local.Close()
			defer remote.Close() // The peer intentionally does not read.

			done := make(chan error, 1)
			go func() {
				_, err := test.new(local).Write([]byte("OPTIONS sip:example.com SIP/2.0\r\n"))
				done <- err
			}()

			select {
			case err := <-done:
				requireDeadlineExceeded(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("write did not stop at its configured timeout")
			}
		})
	}
}

func requireDeadlineExceeded(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("expected a deadline error")
	}

	var netErr net.Error
	if !errors.Is(err, os.ErrDeadlineExceeded) && !(errors.As(err, &netErr) && netErr.Timeout()) {
		t.Fatalf("expected a deadline error, got %v", err)
	}
}

// Signal only when the first writer owns the stream and is about to block.
type observedWriteConn struct {
	net.Conn
	entered chan struct{}
	once    sync.Once
}

func (c *observedWriteConn) Write(b []byte) (int, error) {
	c.once.Do(func() { close(c.entered) })
	return c.Conn.Write(b)
}

func TestByeWriteCancellation(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	raw := &observedWriteConn{Conn: local, entered: make(chan struct{})}
	conn := (&TransportTCP{}).newConnection(raw, 3)
	send := func(ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() {
			req := NewRequest(BYE, Uri{Host: "example.com"})
			req.SetTransport("TCP")
			tx := NewClientTx("bye", req, conn, DefaultLogger())
			err := tx.init(ctx)
			tx.Terminate()
			done <- err
		}()
		return done
	}
	check := func(done <-chan error, want error) {
		t.Helper()
		select {
		case err := <-done:
			if !errors.Is(err, want) || !errors.Is(err, ErrTransactionTransport) {
				t.Fatalf("BYE write = %v, want transport failure wrapping %v", err, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("BYE remained blocked")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := send(ctx)
	select {
	case <-raw.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first BYE never acquired stream")
	}
	queued, stop := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer stop()
	check(send(queued), context.DeadlineExceeded)
	select {
	case err := <-first:
		t.Fatalf("queued cancellation interrupted another writer: %v", err)
	default:
	}
	cancel()
	check(first, context.Canceled)

	// A zero-byte cancellation must leave the next writer's deadline intact.
	done := make(chan error, 1)
	go func() { _, err := conn.Write([]byte("next")); done <- err }()
	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(peer, buf); err != nil || string(buf) != "next" {
		t.Fatalf("next read = %q, %v", buf, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestSharedDialWaitRespectsDeadline(t *testing.T) {
	pool := newConnectionPool()
	addr := Addr{IP: net.IPv4(127, 0, 0, 1), Port: 5060}
	started, release := make(chan struct{}), make(chan struct{})
	owner := make(chan error, 1)
	go func() {
		_, err := pool.addSingleflight(context.Background(), addr, Addr{}, true, func() (Connection, error) {
			close(started)
			<-release
			return poolTestConnection(), nil
		})
		owner <- err
	}()
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	follower := make(chan error, 1)
	go func() {
		_, err := pool.addSingleflight(ctx, addr, Addr{}, true, func() (Connection, error) {
			return nil, errors.New("unexpected second dial")
		})
		follower <- err
	}()
	select {
	case err := <-follower:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("follower error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("short BYE deadline held by long dial")
	}
	close(release)
	if err := <-owner; err != nil {
		t.Fatalf("owner dial: %v", err)
	}
}

func TestByeWriteTimeoutRetiresTLSFlow(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	cert, roots := selfSignedTLSCert(t, "sip.example.com")
	server := tls.Server(peer, &tls.Config{Certificates: []tls.Certificate{cert}})
	raw := &observedWriteConn{Conn: local, entered: make(chan struct{})}
	client := tls.Client(raw, &tls.Config{RootCAs: roots, ServerName: "sip.example.com"})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	handshake := make(chan error, 1)
	go func() { handshake <- server.HandshakeContext(ctx) }()
	if err := client.HandshakeContext(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-handshake; err != nil {
		t.Fatal(err)
	}

	raw.entered = make(chan struct{})
	raw.once = sync.Once{}
	conn := (&TransportTCP{}).newConnection(client, 2)
	req := NewRequest(BYE, Uri{Host: "sip.example.com"})
	req.SetTransport("TLS")
	tx := NewClientTx("bye", req, conn, DefaultLogger())
	defer tx.Terminate()
	writeCtx, stop := context.WithCancel(ctx)
	defer stop()
	// No reads on the peer after the handshake. A blocked TLS write
	// permanently breaks the flow, so the pool reader must see a close.
	done := make(chan error, 1)
	go func() { done <- tx.init(writeCtx) }()
	select {
	case <-raw.entered:
		stop()
	case <-ctx.Done():
		t.Fatal("TLS BYE did not enter Write")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TLS BYE: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("TLS BYE write did not return")
	}
	if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}
	if _, err := peer.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("read after TLS failure = %v, want closed connection", err)
	}
}

// A pipe gives the packet writer deterministic backpressure and real deadlines.
type blockedPacketConn struct {
	*observedWriteConn
	allowFirst bool
}

func (c *blockedPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) {
	if c.allowFirst {
		c.allowFirst = false
		return len(p), nil
	}
	return c.Write(p)
}

func (c *blockedPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, err := c.Read(p)
	return n, c.RemoteAddr(), err
}

func TestByeUDPWriteCancellation(t *testing.T) {
	for _, test := range []struct {
		name  string
		retry bool
	}{{"initial", false}, {"retransmit", true}} {
		t.Run(test.name, func(t *testing.T) {
			local, peer := net.Pipe()
			defer local.Close()
			defer peer.Close()
			raw := &observedWriteConn{Conn: local, entered: make(chan struct{})}
			conn := &UDPConnection{PacketConn: &blockedPacketConn{raw, test.retry}, Listener: true}
			req := NewRequest(BYE, Uri{Host: "127.0.0.1", Port: 5060})
			tx := NewClientTx("bye", req, conn, DefaultLogger())
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				err := tx.init(ctx)
				if err == nil {
					// The first datagram got through. Wait for the timer's
					// retransmit to enter WriteTo and for the caller to cancel.
					<-ctx.Done()
				}
				tx.Terminate()
				done <- err
			}()
			select {
			case <-raw.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("UDP BYE did not reach WriteTo")
			}
			cancel()
			select {
			case err := <-done:
				if test.retry && err != nil || !test.retry && !errors.Is(err, context.Canceled) {
					t.Fatalf("unexpected UDP BYE init error: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("UDP BYE cancellation did not release transaction")
			}
		})
	}
}
