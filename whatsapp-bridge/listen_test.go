package main

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"slices"
	"testing"
)

func TestListenAddrsAreLocal(t *testing.T) {
	if got := listenAddrs(8081, netip.Prefix{}); !slices.Equal(got, []string{"127.0.0.1:8081", "[::1]:8081"}) {
		t.Errorf("default: %v", got)
	}
	also, err := parseAlsoListen("172.17.0.1/16")
	if err != nil {
		t.Fatal(err)
	}
	if got := listenAddrs(8080, also); len(got) != 3 || got[2] != "172.17.0.1:8080" {
		t.Errorf("with docker: %v", got)
	}
	if _, err := parseAlsoListen("172.17.0.1"); err == nil {
		t.Error("an address without a network must be refused")
	}
}

func TestLocalPeersOnly(t *testing.T) {
	docker := netip.MustParsePrefix("172.17.0.1/16")
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})
	for _, c := range []struct {
		peer string
		also netip.Prefix
		want int
	}{
		{"127.0.0.1:5000", netip.Prefix{}, 200},
		{"[::1]:5000", netip.Prefix{}, 200},
		{"172.17.0.4:5000", docker, 200},
		{"172.17.0.4:5000", netip.Prefix{}, 403},
		{"172.20.10.3:5000", docker, 403},
		{"192.168.68.20:5000", docker, 403},
		{"garbage", docker, 403},
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = c.peer
		w := httptest.NewRecorder()
		localPeersOnly(ok, c.also).ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("%s (also %v) = %d, want %d", c.peer, c.also, w.Code, c.want)
		}
	}
}
