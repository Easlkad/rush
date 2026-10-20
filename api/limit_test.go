package api_test

import (
	"net/netip"
	"testing"
	"time"

	"github.com/Easlkad/rush/api"
	"github.com/Easlkad/rush/internal/stacktest"
	"github.com/Easlkad/rush/queue"
	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/throttlehttp"
)

// Making buyers is limited per client, by the address a trusted proxy
// names; rush-load's buyers, bearing its token, are not held to it.
func TestBuyerLimit(t *testing.T) {
	limit := throttle.NewMemory(throttle.TokenBucket{Capacity: 3, Rate: throttle.Rate{N: 3, Per: 10 * time.Minute}})
	s := stacktest.StartWith(t, stacktest.Config, queue.DefaultConfig, api.Options{BuyerLimit: limit,
		ClientKey: throttlehttp.ClientIP("X-Real-IP", netip.MustParsePrefix("127.0.0.0/8")), LoadToken: "rush-load-token"})

	type out struct {
		Token string `json:"token"`
		Error *struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	try := func(ip, token string) (int, out) {
		var o out
		st := s.DoWith("POST", "/v1/buyers", token, map[string]string{"X-Real-IP": ip}, nil, &o)
		return st, o
	}
	for i := range 3 {
		if st, o := try("192.0.2.1", ""); st != 201 || o.Token == "" {
			t.Fatalf("buyer %d: %d %+v", i, st, o)
		}
	}
	if st, o := try("192.0.2.1", ""); st != 429 || o.Error == nil || o.Error.Code != "rate_limited" {
		t.Fatalf("one buyer too many: %d %+v", st, o)
	}
	if st, _ := try("192.0.2.1", "not-the-load-token"); st != 429 {
		t.Fatalf("with another token: %d", st)
	}
	if st, _ := try("192.0.2.2", ""); st != 201 {
		t.Fatalf("another client: %d", st)
	}
	for i := range 5 {
		if st, _ := try("192.0.2.1", "rush-load-token"); st != 201 {
			t.Fatalf("virtual buyer %d: %d", i, st)
		}
	}
}
