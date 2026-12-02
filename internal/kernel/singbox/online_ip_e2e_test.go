package singbox

import (
	"context"
	"testing"
	"time"

	"github.com/cedar2025/xboard-node/internal/model"
)

// Nodes listen on 0.0.0.0, which Go opens as a dual-stack socket, so an IPv4
// client arrives as ::ffff:a.b.c.d. The online IPs reported to the panel must
// be the plain IPv4 address on every protocol: the panel counts a user's
// devices by distinct IP across nodes, and the same client written two ways
// counts twice.
func TestE2EOnlineIPIsPlainIPv4(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e")
	}
	src := startSource(t)
	for _, base := range e2eSnellMieruProtos[:4] {
		p := base
		node := base.node
		p.node = func(port int) *model.NodeSpec {
			n := node(port)
			n.ListenIP = "0.0.0.0"
			return n
		}
		t.Run(p.name, func(t *testing.T) {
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
			// The IP is listed while the user has a connection open.
			_, alive, _, _ := s.GetUserTraffic(context.Background())
			ips := alive[1]
			if len(ips) != 1 || !ips["127.0.0.1"] {
				t.Fatalf("online IPs for user 1 = %v, want exactly 127.0.0.1", ips)
			}
		})
	}
}
