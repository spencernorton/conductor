package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/spencercnorton/conductor/internal/hdhr"
)

func TestRouterTrustedAndLogoCIDRs(t *testing.T) {
	logosDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(logosDir, "demo.png"), []byte("png"), 0o644); err != nil {
		t.Fatal(err)
	}

	r := NewRouter(Deps{
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Device:   hdhr.Device{DeviceID: "TEST0001", FriendlyName: "Test", BaseURL: "http://example.test:8409", TunerCount: hdhr.StaticTunerCount(4)},
		LogosDir: logosDir,
		SeedLineup: []hdhr.Channel{
			{GuideNumber: "2", GuideName: "Local", URL: "http://example.test:8409/auto/v2"},
		},
		TrustedCIDRs: []netip.Prefix{
			netip.MustParsePrefix("127.0.0.1/32"),
			netip.MustParsePrefix("192.0.2.0/24"),
			netip.MustParsePrefix("::1/128"),
		},
		LogoCIDRs: []netip.Prefix{
			netip.MustParsePrefix("198.51.100.20/32"),
		},
	})

	req := func(path, remoteAddr string, spoofXFF bool) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodGet, path, nil)
		request.RemoteAddr = remoteAddr
		if spoofXFF {
			request.Header.Set("X-Forwarded-For", "127.0.0.1")
		}
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, request)
		return rec
	}

	// Trusted IPv4, IPv4-mapped IPv6, and IPv6 loopback peers are allowed.
	mappedPeer := netip.AddrPortFrom(netip.AddrFrom16(netip.MustParseAddr("192.0.2.15").As16()), 36860).String()
	for _, addr := range []string{"127.0.0.1:41234", mappedPeer, "[::1]:50000"} {
		if got := req("/discover.json", addr, false).Code; got != http.StatusOK {
			t.Fatalf("GET /discover.json from %s = %d, want 200", addr, got)
		}
		if got := req("/metrics", addr, false).Code; got != http.StatusOK {
			t.Fatalf("GET /metrics from %s = %d, want 200", addr, got)
		}
		if got := req("/logos/demo.png", addr, false).Code; got != http.StatusOK {
			t.Fatalf("GET /logos/demo.png from %s = %d, want 200", addr, got)
		}
	}

	// Untrusted peer is rejected on HDHR/stream/metrics/logos even with spoofed XFF.
	for _, path := range []string{"/", "/discover.json", "/lineup.json", "/metrics", "/auto/v2", "/jellyfin/discover.json", "/logos/demo.png"} {
		rec := req(path, "203.0.113.44:55555", true)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("GET %s from untrusted peer = %d, want 403", path, rec.Code)
		}
	}
	// Jellyfin stream endpoint returns an empty-bodied 403.
	jRec := req("/jellyfin/auto/v2", "203.0.113.44:55555", true)
	if jRec.Code != http.StatusForbidden || jRec.Body.Len() != 0 {
		t.Fatalf("GET /jellyfin/auto/v2 from untrusted = (%d, %dB), want (403, 0B)", jRec.Code, jRec.Body.Len())
	}

	// Logo proxy peer gets /logos/ only; operational and stream routes stay 403.
	if got := req("/logos/demo.png", "198.51.100.20:44444", false).Code; got != http.StatusOK {
		t.Fatalf("GET /logos/demo.png from LogoCIDR = %d, want 200", got)
	}
	for _, path := range []string{"/discover.json", "/metrics", "/auto/v2", "/jellyfin/auto/v2"} {
		if got := req(path, "198.51.100.20:44444", false).Code; got != http.StatusForbidden {
			t.Fatalf("GET %s from LogoCIDR = %d, want 403", path, got)
		}
	}

	// Health probes remain reachable.
	if got := req("/healthz", "203.0.113.44:55555", false).Code; got != http.StatusOK {
		t.Fatalf("GET /healthz from untrusted = %d, want 200", got)
	}
}
