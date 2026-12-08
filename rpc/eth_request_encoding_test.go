package rpc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Conflux-Chain/confura/rpc/handler"
	rpcutil "github.com/Conflux-Chain/confura/util/rpc"
	rp "github.com/openweb3/go-rpc-provider"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEthFullNodeRequestEncoding(t *testing.T) {
	const address = `"0x0000000000000000000000000000000000000001"`
	const pendingParams = `[` + address + `,"0x0","0x10"]`
	const pendingResult = `{"pendingTransactions":[],"pendingCount":"0x0"}`
	const overrideParams = `[{"to":` + address + `},"latest",{},{"gasLimit":"0x100000","baseFeePerGas":"0x0"}]`

	tests := []struct {
		name   string
		method string
		params string
		result string
	}{
		{"pending quantities", "eth_getAccountPendingTransactions", pendingParams, pendingResult},
		{"call block overrides", "eth_call", overrideParams, `"0x"`},
		{"estimate gas block overrides", "eth_estimateGas", overrideParams, `"0x5208"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID     json.RawMessage `json:"id"`
					Method string          `json:"method"`
					Params json.RawMessage `json:"params"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if !assert.Equal(t, test.method, req.Method) || !assert.JSONEq(t, test.params, string(req.Params)) {
					_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + string(req.ID) + `,"error":{"code":-32602,"message":"invalid params"}}`))
					return
				}
				_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + string(req.ID) + `,"result":` + test.result + `}`))
			}))
			t.Cleanup(upstream.Close)

			client, err := rpcutil.NewEthClient(upstream.URL)
			require.NoError(t, err)
			w3c, err := rpcutil.NewWeb3goClient(upstream.URL, client, nil, nil)
			require.NoError(t, err)
			t.Cleanup(w3c.Close)

			server := rp.NewServer()
			t.Cleanup(server.Stop)
			require.NoError(t, server.RegisterName("eth", &ethAPI{stateHandler: handler.NewEthStateHandler(nil)}))

			body := `{"jsonrpc":"2.0","id":1,"method":"` + test.method + `","params":` + test.params + `}`
			request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			request = request.WithContext(context.WithValue(request.Context(), ctxKeyClient, w3c))
			response := httptest.NewRecorder()
			server.ServeHTTP(response, request)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":1,"result":`+test.result+`}`, response.Body.String())
		})
	}
}
