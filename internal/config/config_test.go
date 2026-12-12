package config

import (
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestLogosDirDefault(t *testing.T) {
	t.Setenv("CONDUCTOR_LOGOS_DIR", "")
	if got := logosDirDefault("/var/lib/conductor"); got != "/var/lib/conductor/logos" {
		t.Fatalf("default logos dir = %q", got)
	}

	t.Setenv("CONDUCTOR_LOGOS_DIR", "/srv/operator-logos")
	if got := logosDirDefault("/var/lib/conductor"); got != "/srv/operator-logos" {
		t.Fatalf("operator logos dir = %q", got)
	}
}

func TestLoadPPVDisplayTimezone(t *testing.T) {
	t.Setenv("CONDUCTOR_DATA_DIR", t.TempDir())
	t.Setenv("CONDUCTOR_DEVICE_ID", "A1B2C3D4")
	t.Setenv("CONDUCTOR_PPV_DISPLAY_TIMEZONE", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PPVDisplayTimezone != "America/Denver" {
		t.Fatalf("default PPV display timezone = %q", cfg.PPVDisplayTimezone)
	}

	t.Setenv("CONDUCTOR_PPV_DISPLAY_TIMEZONE", "America/New_York")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PPVDisplayTimezone != "America/New_York" {
		t.Fatalf("configured PPV display timezone = %q", cfg.PPVDisplayTimezone)
	}

	t.Setenv("CONDUCTOR_PPV_DISPLAY_TIMEZONE", "Mars/Olympus_Mons")
	if _, err := Load(); err == nil ||
		!strings.Contains(err.Error(), "CONDUCTOR_PPV_DISPLAY_TIMEZONE") {
		t.Fatalf("invalid timezone error = %v", err)
	}
}

func TestLoadDVRAdmissionConfig(t *testing.T) {
	t.Setenv("CONDUCTOR_DATA_DIR", t.TempDir())
	t.Setenv("CONDUCTOR_DEVICE_ID", "A1B2C3D4")
	t.Setenv("CONDUCTOR_DVR_LIVE_RESERVE", "")
	t.Setenv("CONDUCTOR_DVR_DEFAULT_PRIORITY", "")
	t.Setenv("CONDUCTOR_DVR_CAPACITY_RETRY_INTERVAL", "")
	t.Setenv("CONDUCTOR_DVR_CAPACITY_RETRY_WINDOW", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DVRLiveReserve != 1 || cfg.DVRDefaultPriority != 100 {
		t.Fatalf("defaults reserve=%d priority=%d, want 1/100",
			cfg.DVRLiveReserve, cfg.DVRDefaultPriority)
	}

	t.Setenv("CONDUCTOR_DVR_LIVE_RESERVE", "0")
	t.Setenv("CONDUCTOR_DVR_DEFAULT_PRIORITY", "25")
	t.Setenv("CONDUCTOR_DVR_CAPACITY_RETRY_INTERVAL", "750ms")
	t.Setenv("CONDUCTOR_DVR_CAPACITY_RETRY_WINDOW", "3m")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DVRLiveReserve != 0 || cfg.DVRDefaultPriority != 25 ||
		cfg.DVRCapacityRetryInterval != 750*time.Millisecond ||
		cfg.DVRCapacityRetryWindow != 3*time.Minute {
		t.Fatalf("configured DVR admission values: %+v", cfg)
	}

	for _, tc := range []struct {
		name, key, value string
	}{
		{"negative reserve", "CONDUCTOR_DVR_LIVE_RESERVE", "-1"},
		{"invalid reserve", "CONDUCTOR_DVR_LIVE_RESERVE", "many"},
		{"zero priority", "CONDUCTOR_DVR_DEFAULT_PRIORITY", "0"},
		{"negative retry", "CONDUCTOR_DVR_CAPACITY_RETRY_WINDOW", "-1s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Reset all knobs so only this case is invalid.
			t.Setenv("CONDUCTOR_DVR_LIVE_RESERVE", "1")
			t.Setenv("CONDUCTOR_DVR_DEFAULT_PRIORITY", "100")
			t.Setenv("CONDUCTOR_DVR_CAPACITY_RETRY_INTERVAL", "5s")
			t.Setenv("CONDUCTOR_DVR_CAPACITY_RETRY_WINDOW", "5m")
			t.Setenv(tc.key, tc.value)
			if _, err := Load(); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("Load error=%v, want %s validation", err, tc.key)
			}
		})
	}
}

func TestParseUpstreamProxy(t *testing.T) {
	if u, err := parseUpstreamProxy(" "); u != nil || err != nil {
		t.Fatalf("blank = %v, %v; want direct", u, err)
	}
	withCreds := (&url.URL{Scheme: "http", User: url.UserPassword("user", "secret"), Host: "proxy.example:8888"}).String()
	u, err := parseUpstreamProxy(withCreds)
	if err != nil || u.Host != "proxy.example:8888" || u.User.Username() != "user" {
		t.Fatalf("proxy = %v, %v", u, err)
	}
	userinfo := "user:" + "secret" + "@"
	for _, bad := range []string{
		"proxy.example:8888",
		"socks5://proxy.example:1080",
		"http://" + userinfo,
		"http://" + userinfo + "proxy.example",
		"http://" + userinfo + "proxy.example:%zz",
	} {
		if _, err := parseUpstreamProxy(bad); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("%q: err = %v; want an error that does not echo the password", bad, err)
		}
	}
}

func TestLoadCommskipDryRunDefaultsTrue(t *testing.T) {
	t.Setenv("CONDUCTOR_DATA_DIR", t.TempDir())
	t.Setenv("CONDUCTOR_DEVICE_ID", "A1B2C3D4")
	t.Setenv("CONDUCTOR_COMMSKIP_DRY_RUN", "")
	if cfg, err := Load(); err != nil || !cfg.CommskipDryRun {
		t.Fatalf("unset: dry run = %v, err %v", cfg.CommskipDryRun, err)
	}
	t.Setenv("CONDUCTOR_COMMSKIP_DRY_RUN", "false")
	if cfg, err := Load(); err != nil || cfg.CommskipDryRun {
		t.Fatalf("false: dry run still on, err %v", err)
	}
}

func TestLoadPosterWorkerBatchDefaults(t *testing.T) {
	t.Setenv("CONDUCTOR_DATA_DIR", t.TempDir())
	t.Setenv("CONDUCTOR_DEVICE_ID", "A1B2C3D4")
	t.Setenv("CONDUCTOR_POSTER_INTERVAL", "")
	t.Setenv("CONDUCTOR_POSTER_MAX_PER_PASS", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PosterInterval != time.Hour || cfg.PosterMaxPerPass != 6 {
		t.Fatalf("defaults interval=%v max=%d, want 1h/6", cfg.PosterInterval, cfg.PosterMaxPerPass)
	}

	t.Setenv("CONDUCTOR_POSTER_INTERVAL", "30m")
	t.Setenv("CONDUCTOR_POSTER_MAX_PER_PASS", "4")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.PosterInterval != 30*time.Minute || cfg.PosterMaxPerPass != 4 {
		t.Fatalf("configured interval=%v max=%d, want 30m/4", cfg.PosterInterval, cfg.PosterMaxPerPass)
	}

	for _, bad := range []string{"0", "-1", "many"} {
		t.Setenv("CONDUCTOR_POSTER_MAX_PER_PASS", bad)
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), "CONDUCTOR_POSTER_MAX_PER_PASS") {
			t.Fatalf("bad=%q: err=%v, want CONDUCTOR_POSTER_MAX_PER_PASS validation", bad, err)
		}
	}
}

func TestLoadDVRRetentionDefaults(t *testing.T) {
	t.Setenv("CONDUCTOR_DATA_DIR", t.TempDir())
	t.Setenv("CONDUCTOR_DEVICE_ID", "A1B2C3D4")
	t.Setenv("CONDUCTOR_DVR_UNREQUESTED_RETENTION", "")
	t.Setenv("CONDUCTOR_DVR_IMPORTED_GRACE", "")
	t.Setenv("CONDUCTOR_DVR_DIAGNOSTIC_RETENTION", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DVRUnrequestedRetention != 720*time.Hour ||
		cfg.DVRImportedGrace != 15*time.Minute ||
		cfg.DVRDiagnosticRetention != 24*time.Hour {
		t.Fatalf("unexpected defaults: unrequested=%v grace=%v diag=%v",
			cfg.DVRUnrequestedRetention, cfg.DVRImportedGrace, cfg.DVRDiagnosticRetention)
	}

	t.Setenv("CONDUCTOR_DVR_UNREQUESTED_RETENTION", "0")
	t.Setenv("CONDUCTOR_DVR_IMPORTED_GRACE", "30m")
	t.Setenv("CONDUCTOR_DVR_DIAGNOSTIC_RETENTION", "48h")
	cfg, err = Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DVRUnrequestedRetention != -1 ||
		cfg.DVRImportedGrace != 30*time.Minute ||
		cfg.DVRDiagnosticRetention != 48*time.Hour {
		t.Fatalf("unexpected configured retention: unrequested=%v grace=%v diag=%v",
			cfg.DVRUnrequestedRetention, cfg.DVRImportedGrace, cfg.DVRDiagnosticRetention)
	}

	for _, key := range []string{
		"CONDUCTOR_DVR_UNREQUESTED_RETENTION",
		"CONDUCTOR_DVR_IMPORTED_GRACE",
		"CONDUCTOR_DVR_DIAGNOSTIC_RETENTION",
	} {
		t.Setenv("CONDUCTOR_DVR_UNREQUESTED_RETENTION", "720h")
		t.Setenv("CONDUCTOR_DVR_IMPORTED_GRACE", "15m")
		t.Setenv("CONDUCTOR_DVR_DIAGNOSTIC_RETENTION", "24h")
		t.Setenv(key, "-5m")
		if _, err := Load(); err == nil || !strings.Contains(err.Error(), key) {
			t.Fatalf("key=%s err=%v, want validation error", key, err)
		}
	}
}

func TestParseCIDRList(t *testing.T) {
	got, err := parseCIDRList("")
	if err != nil || len(got) != 0 {
		t.Fatalf("empty = (%v, %v), want (nil, nil)", got, err)
	}
	got, err = parseCIDRList("127.0.0.1/32, ::1, 192.0.2.0/24, 198.51.100.10")
	if err != nil {
		t.Fatalf("parseCIDRList valid: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("len = %d, want 4", len(got))
	}
	if got[1].String() != "::1/128" || got[3].String() != "198.51.100.10/32" {
		t.Fatalf("normalized bare IPs = [%s, %s], want [::1/128, 198.51.100.10/32]", got[1], got[3])
	}
	if _, err := parseCIDRList("192.0.2.0/24, not-an-ip"); err == nil {
		t.Fatal("expected error for invalid IP")
	}
	if _, err := parseCIDRList("192.0.2.0/99"); err == nil {
		t.Fatal("expected error for invalid CIDR prefix")
	}
	if _, err := parseCIDRList(" , , "); err == nil {
		t.Fatal("expected error for comma-only CIDR list")
	}
	mappedNet := netip.PrefixFrom(netip.AddrFrom16(netip.MustParseAddr("192.0.2.0").As16()), 120).String()
	mappedHost := netip.AddrFrom16(netip.MustParseAddr("198.51.100.7").As16()).String()
	mapped, err := parseCIDRList(mappedNet + ", " + mappedHost)
	if err != nil || len(mapped) != 2 {
		t.Fatalf("mapped = (%v, %v), want 2 entries", mapped, err)
	}
	if mapped[0].String() != "192.0.2.0/24" || mapped[1].String() != "198.51.100.7/32" {
		t.Fatalf("mapped normalized = [%s, %s], want [192.0.2.0/24, 198.51.100.7/32]", mapped[0], mapped[1])
	}
}
