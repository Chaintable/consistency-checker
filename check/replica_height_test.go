package check

import (
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Chaintable/consistency-checker/config"
	"github.com/Chaintable/consistency-checker/nodes"
	"github.com/ethereum/go-ethereum/common/hexutil"
)

func TestCheckReplicaHeight(t *testing.T) {
	tests := []struct {
		name        string
		heights     []uint64
		kafkaHeight uint64
		readyRatio  float64
		want        string
	}{
		{
			name:        "minimum ready height above signed range",
			heights:     []uint64{math.MaxUint64, math.MaxInt64 + 1, 10},
			kafkaHeight: math.MaxInt64 + 1,
			readyRatio:  0.5,
			want:        "0x8000000000000000",
		},
		{
			name:        "no ready nodes at zero threshold",
			heights:     []uint64{10},
			kafkaHeight: 11,
			readyRatio:  0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			previousNodeMap := nodes.NodeMap
			nodes.NodeMap = nodes.NewRWMap()
			t.Cleanup(func() { nodes.NodeMap = previousNodeMap })

			for _, height := range tt.heights {
				result := hexutil.EncodeUint64(height)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					fmt.Fprintf(w, "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":%q}", result)
				}))
				t.Cleanup(server.Close)

				addr := server.Listener.Addr().(*net.TCPAddr)
				nodes.NodeMap.SetByIP(addr.String(), nodes.Node{Address: addr.IP.String(), Port: addr.Port})
			}

			checker := &Checker{config: &config.Config{ReadyRatio: tt.readyRatio, RpcNodeTimeout: 1000}}
			state, err := checker.check(tt.kafkaHeight)
			if err != nil {
				t.Fatal(err)
			}
			if tt.want == "" {
				if state.LatestBlockNumber != nil {
					t.Fatalf("unexpected publishable height: %s", state.LatestBlockNumber)
				}
				return
			}
			if state.LatestBlockNumber == nil || state.LatestBlockNumber.String() != tt.want {
				t.Fatalf("publishable height = %v, want %s", state.LatestBlockNumber, tt.want)
			}
		})
	}
}
