package store_test

import (
	"context"
	"math"
	"testing"

	"github.com/google/uuid"

	"github.com/spencercnorton/conductor/internal/store"
)

func sourceHealth(t *testing.T, db *store.DB, id uuid.UUID) float64 {
	t.Helper()
	sources, err := db.ListChannelSources(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sources {
		if s.ID == id {
			return s.HealthScore
		}
	}
	t.Fatalf("source %s not found", id)
	return 0
}

// A working source that took a boundary storm's failures must recover in a
// handful of clean sessions, not twenty: success is credited once per pump
// lifetime, so the old flat +0.05 pinned working sources at 0.0 for weeks.
func TestIntegrationSourceHealthRecoversProportionally(t *testing.T) {
	skipIfNoIntegration(t)
	db := freshDB(t)
	ctx := context.Background()
	providerID, _ := seedProviderWithCredentials(t, db, 1, 1)
	ch := seedLeaseChannel(t, db, providerID, 901, 1)
	sources, err := db.ListChannelSources(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var id uuid.UUID
	for _, s := range sources {
		if s.ChannelID == ch.ID {
			id = s.ID
		}
	}
	if id == uuid.Nil {
		t.Fatal("seeded source not found")
	}
	approx := func(step string, want float64) {
		t.Helper()
		if got := sourceHealth(t, db, id); math.Abs(got-want) > 0.01 {
			t.Fatalf("%s: health=%.4f, want %.4f", step, got, want)
		}
	}
	for i := 0; i < 5; i++ {
		if err := db.MarkSourceFailure(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	approx("five failures floor at 0", 0)
	want := 0.0
	for i := 1; i <= 5; i++ {
		if err := db.MarkSourceSuccess(ctx, id); err != nil {
			t.Fatal(err)
		}
		want += 0.25 * (1 - want)
	}
	approx("five clean sessions", want) // 0.7627
	if want < 0.76 {
		t.Fatalf("expected the fifth clean session to reach ~0.76, got %.4f", want)
	}
	if err := db.MarkSourceFailure(ctx, id); err != nil {
		t.Fatal(err)
	}
	approx("one failure after recovery", want-0.2)
	for i := 0; i < 30; i++ {
		if err := db.MarkSourceSuccess(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if got := sourceHealth(t, db, id); got > 1.0 || got < 0.99 {
		t.Fatalf("thirty clean sessions: health=%.4f, want capped at 1.0", got)
	}
}

func TestIntegrationDegradedPrimaryYieldsToHealthyBackup(t *testing.T) {
	skipIfNoIntegration(t)
	db := freshDB(t)
	ctx := context.Background()
	providerID, _ := seedProviderWithCredentials(t, db, 1, 1)
	ch, err := db.CreateChannel(ctx, store.Channel{Number: 902, Name: "health-tier", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	primary, err := db.CreateChannelSource(ctx, store.ChannelSource{
		ChannelID: ch.ID, ProviderID: providerID, UpstreamURL: "http://p.test/primary",
		Priority: 0, HealthScore: 0.25, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	backup, err := db.CreateChannelSource(ctx, store.ChannelSource{
		ChannelID: ch.ID, ProviderID: providerID, UpstreamURL: "http://p.test/backup",
		Priority: 1, HealthScore: 0.85, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	sources, err := db.ListSourcesForChannel(ctx, ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(sources) != 2 || sources[0].ID != backup.ID || sources[1].ID != primary.ID {
		t.Fatalf("degraded primary order = [%s, %s], want healthy backup first", sources[0].ID, sources[1].ID)
	}

	// A recent failure keeps the degraded primary behind the healthy backup.
	if err := db.MarkSourceFailure(ctx, primary.ID); err != nil {
		t.Fatal(err)
	}
	sources, err = db.ListSourcesForChannel(ctx, ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if sources[0].ID != backup.ID {
		t.Fatalf("recently failed primary overtook healthy backup: got %s first", sources[0].ID)
	}

	// After the 6-hour demotion cooldown elapses, the primary is eligible for a recovery probe.
	if _, err := db.Pool.Exec(ctx, `UPDATE channel_source SET last_failure_at = now() - interval '7 hours' WHERE id = $1`, primary.ID); err != nil {
		t.Fatal(err)
	}
	sources, err = db.ListSourcesForChannel(ctx, ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if sources[0].ID != primary.ID {
		t.Fatalf("aged degraded primary did not re-promote for recovery probe: got %s first", sources[0].ID)
	}

	// A fresh failure re-demotes it; recovering health_score >= 0.5 immediately reclaims priority=0 order.
	if err := db.MarkSourceFailure(ctx, primary.ID); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := db.MarkSourceSuccess(ctx, primary.ID); err != nil {
			t.Fatal(err)
		}
	}
	sources, err = db.ListSourcesForChannel(ctx, ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if sources[0].ID != primary.ID {
		t.Fatalf("recovered primary (health=%.2f) did not reclaim first place", sources[1].HealthScore)
	}
}
