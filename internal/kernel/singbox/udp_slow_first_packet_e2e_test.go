package singbox

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/model"
)

// The panel puts {"action":"sniff"} first in every sing-box node's routes.
// Sniffing a UDP association waits 300ms for its first packet; when none
// arrives by then the association must carry on, as it does for a client
// that sets up UDP and sends its first packet a second later.
func TestE2EUDPSlowFirstPacketWithSniff(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e")
	}
	echo, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer echo.Close()
	go func() {
		b := make([]byte, 2048)
		for {
			n, a, err := echo.ReadFrom(b)
			if err != nil {
				return
			}
			echo.WriteTo(b[:n], a)
		}
	}()
	sniffRoutes := append([]map[string]any{{"action": "sniff"}}, e2eAllowLoopback...)
	for _, base := range e2eSnellMieruProtos[:3] {
		for _, delay := range []time.Duration{0, time.Second} {
			p := base
			node := base.node
			p.node = func(port int) *model.NodeSpec {
				n := node(port)
				n.CustomRoutes = sniffRoutes
				return n
			}
			t.Run(fmt.Sprintf("%s/delay=%v", p.name, delay), func(t *testing.T) {
				_, port := startServer(t, p, []model.UserSpec{{ID: 1, UUID: e2eUUIDA}})
				cp := startClient(t, p.outbound(port, e2eUUIDA))
				if err := socksUDPRoundTrip(cp, echo.LocalAddr().(*net.UDPAddr), delay, nil); err != nil {
					t.Fatal(err)
				}
			})
		}
		// A Chromium QUIC Initial whose ClientHello continues in a second
		// packet: the sniffer asks for more, the client waits for the
		// server, and the sniff has to give up after 300ms and pass the
		// packet on rather than drop the association.
		p := base
		node := base.node
		p.node = func(port int) *model.NodeSpec {
			n := node(port)
			n.CustomRoutes = sniffRoutes
			return n
		}
		t.Run(p.name+"/quic-fragment", func(t *testing.T) {
			first, _ := hex.DecodeString(chromiumQUICFirstFragmentHex)
			_, port := startServer(t, p, []model.UserSpec{{ID: 1, UUID: e2eUUIDA}})
			cp := startClient(t, p.outbound(port, e2eUUIDA))
			if err := socksUDPRoundTrip(cp, echo.LocalAddr().(*net.UDPAddr), 0, first); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// socksUDPRoundTrip opens a SOCKS5 UDP association, waits, then sends three
// datagrams and expects each echoed back.
// With first set, that datagram goes first and must be echoed too.
func socksUDPRoundTrip(proxyPort int, dst *net.UDPAddr, wait time.Duration, first []byte) error {
	c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", proxyPort))
	if err != nil {
		return err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(15 * time.Second))
	if _, err := c.Write([]byte{5, 1, 0}); err != nil {
		return err
	}
	r := make([]byte, 2)
	if _, err := io.ReadFull(c, r); err != nil {
		return fmt.Errorf("greeting: %w", err)
	}
	if _, err := c.Write([]byte{5, 3, 0, 1, 0, 0, 0, 0, 0, 0}); err != nil {
		return err
	}
	rep := make([]byte, 10)
	if _, err := io.ReadFull(c, rep); err != nil || rep[1] != 0 {
		return fmt.Errorf("associate: %v %v", rep, err)
	}
	relay := &net.UDPAddr{IP: net.IP(rep[4:8]), Port: int(binary.BigEndian.Uint16(rep[8:10]))}
	if relay.IP.IsUnspecified() {
		relay.IP = net.IPv4(127, 0, 0, 1)
	}
	u, err := net.DialUDP("udp", nil, relay)
	if err != nil {
		return err
	}
	defer u.Close()
	time.Sleep(wait)
	hdr := []byte{0, 0, 0, 1}
	hdr = append(hdr, dst.IP.To4()...)
	hdr = binary.BigEndian.AppendUint16(hdr, uint16(dst.Port))
	buf := make([]byte, 2048)
	for i := 0; i < 3; i++ {
		payload := []byte(fmt.Sprintf("ping-%d", i))
		if i == 0 && first != nil {
			payload = first
		}
		if _, err := u.Write(append(append([]byte{}, hdr...), payload...)); err != nil {
			return err
		}
		u.SetReadDeadline(time.Now().Add(3 * time.Second))
		n, err := u.Read(buf)
		if err != nil {
			return fmt.Errorf("datagram %d: no reply: %w", i, err)
		}
		if !bytes.HasSuffix(buf[:n], payload) {
			return fmt.Errorf("datagram %d: got %q", i, buf[:n])
		}
	}
	return nil
}
