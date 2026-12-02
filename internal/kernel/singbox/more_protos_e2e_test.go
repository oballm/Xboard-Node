package singbox

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/model"
)

// anytls, vmess+ws and vless+ws through the checks snell and mieru went
// through; vless (tcp) and hysteria2 run alongside for comparison.

var e2eWSProtos = []e2eProto{
	{
		name: "vmess-ws",
		node: func(p int) *model.NodeSpec {
			return &model.NodeSpec{Protocol: "vmess", ListenIP: "127.0.0.1", ServerPort: p, Network: "ws",
				NetworkSettings: map[string]any{"path": "/ws"}, CustomRoutes: e2eAllowLoopback}
		},
		outbound: func(p int, u string) string {
			return fmt.Sprintf(`{"type":"vmess","tag":"out","server":"127.0.0.1","server_port":%d,"uuid":%q,"security":"auto","transport":{"type":"ws","path":"/ws"}}`, p, u)
		},
	},
	{
		name: "vless-ws",
		node: func(p int) *model.NodeSpec {
			return &model.NodeSpec{Protocol: "vless", ListenIP: "127.0.0.1", ServerPort: p, Network: "ws",
				NetworkSettings: map[string]any{"path": "/ws"}, CustomRoutes: e2eAllowLoopback}
		},
		outbound: func(p int, u string) string {
			return fmt.Sprintf(`{"type":"vless","tag":"out","server":"127.0.0.1","server_port":%d,"uuid":%q,"transport":{"type":"ws","path":"/ws"}}`, p, u)
		},
	},
}

func init() { e2eProtos = append(e2eProtos, e2eWSProtos...) }

var e2eSniffFirst = append([]map[string]any{{"action": "sniff"}}, e2eAllowLoopback...)

func withNode(base e2eProto, mod func(*model.NodeSpec)) e2eProto {
	p := base
	node := base.node
	p.node = func(port int) *model.NodeSpec { n := node(port); mod(n); return n }
	return p
}

// e2eProtos is anytls, vless, hysteria2, vmess-ws, vless-ws.
func moreProtos() []e2eProto { return e2eProtos }

func TestE2EMoreOnlineIPIsPlainIPv4(t *testing.T) {
	src := startSource(t)
	for _, base := range moreProtos() {
		p := withNode(base, func(n *model.NodeSpec) { n.ListenIP = "0.0.0.0" })
		t.Run(p.name, func(t *testing.T) {
			skipAnyTLSUnderRace(t, p.name)
			s, port := startServer(t, p, []model.UserSpec{{ID: 1, UUID: e2eUUIDA}})
			cp := startClient(t, p.outbound(port, e2eUUIDA))
			st, err := openStream(t, cp, src)
			if err != nil {
				t.Fatal(err)
			}
			defer st.conn.Close()
			if !st.flowing(2 * time.Second) {
				t.Fatal("stream not flowing")
			}
			_, alive, _, _ := s.GetUserTraffic(context.Background())
			if ips := alive[1]; len(ips) != 1 || !ips["127.0.0.1"] {
				t.Fatalf("online IPs = %v, want exactly 127.0.0.1", ips)
			}
		})
	}
}

// UDP through the sniff route: an immediate and a late first packet, and a
// QUIC ClientHello fragment followed 1s later by a second packet (a client
// retransmit): both packets must arrive.
func TestE2EMoreUDPWithSniff(t *testing.T) {
	echo := startEcho(t)
	quic, _ := hex.DecodeString(chromiumQUICFirstFragmentHex)
	for _, base := range moreProtos() {
		p := withNode(base, func(n *model.NodeSpec) { n.CustomRoutes = e2eSniffFirst })
		t.Run(p.name, func(t *testing.T) {
			skipAnyTLSUnderRace(t, p.name)
			s, port := startServer(t, p, []model.UserSpec{{ID: 1, UUID: e2eUUIDA}})
			cp := startClient(t, p.outbound(port, e2eUUIDA))
			for _, c := range []struct {
				name  string
				wait  time.Duration
				first []byte
			}{{"delay=0", 0, nil}, {"delay=1s", time.Second, nil}} {
				if err := socksUDPRoundTrip(cp, echo, c.wait, c.first); err != nil {
					t.Errorf("%s: %v", c.name, err)
				}
			}
			if got := quicThenRetransmit(cp, echo, quic); !strings.Contains(got, "first@") || !strings.Contains(got, "second@") {
				t.Errorf("quic-fragment with retransmit: %s", got)
			}
			traffic, _, _, _ := s.GetUserTraffic(context.Background())
			if traffic[1][0] == 0 || traffic[1][1] == 0 {
				t.Errorf("UDP not billed: %v", traffic[1])
			}
		})
	}
}

// A download read to the end is billed exactly, sniff route in front.
func TestE2EMoreBillingExact(t *testing.T) {
	const reqLen, respLen, rounds = 1234, 10<<20 + 567, 3
	src := startExactSource(t, reqLen, respLen)
	for _, base := range moreProtos() {
		p := withNode(base, func(n *model.NodeSpec) { n.CustomRoutes = e2eSniffFirst })
		t.Run(p.name, func(t *testing.T) {
			skipAnyTLSUnderRace(t, p.name)
			s, port := startServer(t, p, []model.UserSpec{{ID: 1, UUID: e2eUUIDA}})
			cp := startClient(t, p.outbound(port, e2eUUIDA))
			for i := 0; i < rounds; i++ {
				c, br := connectTunnel(t, cp, src)
				c.Write(bytes.Repeat([]byte{'r'}, reqLen))
				n, err := io.Copy(io.Discard, br)
				c.Close()
				if err != nil || n != respLen {
					t.Fatalf("round %d: read %d (%v), want %d", i, n, err, respLen)
				}
			}
			time.Sleep(500 * time.Millisecond)
			traffic, _, _, _ := s.GetUserTraffic(context.Background())
			if want := [2]int64{rounds * reqLen, rounds * respLen}; traffic[1] != want {
				t.Fatalf("billed up/down = %v, want %v", traffic[1], want)
			}
		})
	}
}

// A stream nobody reads must not hold up another stream of the same user.
func TestE2EMoreStalledStream(t *testing.T) {
	src := startSource(t)
	for _, p := range moreProtos() {
		t.Run(p.name, func(t *testing.T) {
			skipAnyTLSUnderRace(t, p.name)
			_, port := startServer(t, p, []model.UserSpec{{ID: 1, UUID: e2eUUIDA}})
			cp := startClient(t, p.outbound(port, e2eUUIDA))
			stalled, _ := connectTunnel(t, cp, src)
			defer stalled.Close()
			time.Sleep(3 * time.Second) // let the unread stream fill its buffers
			st, err := openStream(t, cp, src)
			if err != nil {
				t.Fatal(err)
			}
			defer st.conn.Close()
			if !st.flowing(2 * time.Second) {
				t.Errorf("second stream stalled (%d bytes)", st.bytes.Load())
			}
		})
	}
}

func startEcho(t *testing.T) *net.UDPAddr {
	t.Helper()
	echo, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { echo.Close() })
	go func() {
		b := make([]byte, 65536)
		for {
			n, a, err := echo.ReadFrom(b)
			if err != nil {
				return
			}
			echo.WriteTo(b[:n], a)
		}
	}()
	return echo.LocalAddr().(*net.UDPAddr)
}

// startExactSource reads reqLen bytes from each client, sends respLen, closes.
func startExactSource(t *testing.T, reqLen, respLen int) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				if _, err := io.ReadFull(c, make([]byte, reqLen)); err != nil {
					return
				}
				c.Write(bytes.Repeat([]byte{'x'}, respLen))
			}()
		}
	}()
	return l.Addr().(*net.TCPAddr).Port
}

func connectTunnel(t *testing.T, clientPort, dst int) (net.Conn, *bufio.Reader) {
	t.Helper()
	c, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", clientPort), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	target := fmt.Sprintf("127.0.0.1:%d", dst)
	fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target)
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	br := bufio.NewReader(c)
	status, err := br.ReadString('\n')
	if err != nil || !strings.Contains(status, " 200") {
		c.Close()
		t.Fatalf("CONNECT: %q %v", status, err)
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			c.Close()
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
	}
	c.SetReadDeadline(time.Now().Add(30 * time.Second))
	return c, br
}

// quicThenRetransmit sends the QUIC fragment, then a short datagram 1s
// later, and reports which echoes come back and when.
func quicThenRetransmit(proxyPort int, dst *net.UDPAddr, first []byte) string {
	c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", proxyPort))
	if err != nil {
		return err.Error()
	}
	defer c.Close()
	c.Write([]byte{5, 1, 0})
	io.ReadFull(c, make([]byte, 2))
	c.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0})
	rep := make([]byte, 10)
	if _, err := io.ReadFull(c, rep); err != nil {
		return err.Error()
	}
	u, err := net.DialUDP("udp", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(binary.BigEndian.Uint16(rep[8:10]))})
	if err != nil {
		return err.Error()
	}
	defer u.Close()
	hdr := append([]byte{0, 0, 0, 1}, dst.IP.To4()...)
	hdr = binary.BigEndian.AppendUint16(hdr, uint16(dst.Port))
	t0 := time.Now()
	u.Write(append(append([]byte{}, hdr...), first...))
	go func() {
		time.Sleep(time.Second)
		u.Write(append(append([]byte{}, hdr...), "second"...))
	}()
	out := ""
	b := make([]byte, 65536)
	for i := 0; i < 2; i++ {
		u.SetReadDeadline(time.Now().Add(4 * time.Second))
		n, err := u.Read(b)
		if err != nil {
			return out + " then nothing"
		}
		what := "second"
		if n > 100 {
			what = "first"
		}
		out += fmt.Sprintf(" %s@%dms", what, time.Since(t0).Milliseconds())
	}
	return out
}
