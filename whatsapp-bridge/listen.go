package main

import (
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"time"
)

// The API has no authentication, so it must not be reachable from other
// devices. It listens on loopback, plus optionally (--also-listen) on one more
// address of this host, such as Docker's bridge, for that network's peers only.

func parseAlsoListen(s string) (netip.Prefix, error) {
	if s == "" {
		return netip.Prefix{}, nil
	}
	return netip.ParsePrefix(s)
}

// listenAddrs returns the addresses to bind. Both loopbacks are needed:
// clients that use "localhost" connect to ::1 first.
func listenAddrs(port int, also netip.Prefix) []string {
	p := strconv.Itoa(port)
	addrs := []string{net.JoinHostPort("127.0.0.1", p), net.JoinHostPort("::1", p)}
	if also.IsValid() {
		addrs = append(addrs, net.JoinHostPort(also.Addr().String(), p))
	}
	return addrs
}

// localPeersOnly refuses peers that are neither loopback nor in also's
// network. Binding alone isn't enough for the extra address: Linux accepts
// packets for any of its addresses on any interface, so a device on the LAN
// could route to it.
func localPeersOnly(next http.Handler, also netip.Prefix) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ap, err := netip.ParseAddrPort(r.RemoteAddr)
		if ip := ap.Addr().Unmap(); err != nil || !(ip.IsLoopback() || also.IsValid() && also.Contains(ip)) {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// serveREST serves h in the background. A failed listener is retried, because
// Docker's bridge may not exist yet when the service starts at boot.
func serveREST(h http.Handler, port int, also netip.Prefix) {
	h = localPeersOnly(h, also)
	for _, addr := range listenAddrs(port, also) {
		go func() {
			for {
				logger.Infof("Starting REST API server on %s...", addr)
				err := http.ListenAndServe(addr, h)
				logger.Errorf("REST API server error on %s, retrying in 10s: %v", addr, err)
				time.Sleep(10 * time.Second)
			}
		}()
	}
}
