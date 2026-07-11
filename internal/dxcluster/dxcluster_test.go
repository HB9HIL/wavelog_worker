package dxcluster

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestRedis(t *testing.T) (*redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	t.Cleanup(mr.Close)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { c.Close() })
	return c, mr
}

func ttlMillis() int { return int(leaderTTL / time.Millisecond) }

// Exactly one of two competing nodes may hold leadership.
func TestRedisElectorSingleLeader(t *testing.T) {
	c, _ := newTestRedis(t)
	ctx := context.Background()
	a, b := NewRedisElector(c), NewRedisElector(c)

	a.campaign(ctx, ttlMillis())
	b.campaign(ctx, ttlMillis())
	if !a.IsLeader() {
		t.Fatal("first campaigner should lead")
	}
	if b.IsLeader() {
		t.Fatal("second node must not lead while the first holds the key")
	}

	// A refresh keeps A leading and never promotes B.
	a.campaign(ctx, ttlMillis())
	b.campaign(ctx, ttlMillis())
	if !a.IsLeader() || b.IsLeader() {
		t.Fatal("leadership should be stable across refreshes")
	}
}

// If the leader stops refreshing, its key expires and a follower takes over.
func TestRedisElectorFailover(t *testing.T) {
	c, mr := newTestRedis(t)
	ctx := context.Background()
	a, b := NewRedisElector(c), NewRedisElector(c)

	a.campaign(ctx, ttlMillis())
	if !a.IsLeader() {
		t.Fatal("a should lead")
	}

	// A dies: no more refreshes. Advance past the TTL so the lock expires.
	mr.FastForward(leaderTTL + time.Second)

	b.campaign(ctx, ttlMillis())
	if !b.IsLeader() {
		t.Fatal("b should take over after a's lock expired")
	}
}

// A graceful release lets a successor take over immediately, without waiting out
// the TTL.
func TestRedisElectorRelease(t *testing.T) {
	c, _ := newTestRedis(t)
	ctx := context.Background()
	a, b := NewRedisElector(c), NewRedisElector(c)

	a.campaign(ctx, ttlMillis())
	if _, err := releaseScript.Run(ctx, c, []string{leaderKey}, a.id).Result(); err != nil {
		t.Fatalf("release: %v", err)
	}
	a.leader.Store(false)

	b.campaign(ctx, ttlMillis())
	if !b.IsLeader() {
		t.Fatal("b should acquire immediately after a released")
	}
}

func TestAlwaysLeader(t *testing.T) {
	var e Elector = AlwaysLeader{}
	if !e.IsLeader() {
		t.Fatal("AlwaysLeader must always lead")
	}
	e.Run(context.Background()) // no-op, must not block
}

func TestParseSpotEvent(t *testing.T) {
	payload := parseSpotEvent(`42["spot",{"type":"spot","data":{"spotted":"DL1ABC","frequency":14074}}]`)
	if payload == nil {
		t.Fatal("expected a payload for a spot event")
	}
	if !strings.Contains(string(payload), `"spot":`) || !strings.Contains(string(payload), "DL1ABC") {
		t.Fatalf("unexpected payload: %s", payload)
	}

	// Non-spot events, keepalives and malformed frames are ignored.
	for _, frame := range []string{
		`42["connected",{"message":"hi"}]`,
		`42["spot",{"type":"spot"}]`, // no data
		`2`,                          // engine.io ping
		`40`,                         // socket.io connect ack
		`garbage`,
	} {
		if p := parseSpotEvent(frame); p != nil {
			t.Fatalf("frame %q should be ignored, got %s", frame, p)
		}
	}
}

func TestSocketIOURL(t *testing.T) {
	ws, origin, err := socketIOURL("https://dxc.hamdata.app/dxcache")
	if err != nil {
		t.Fatal(err)
	}
	if want := "wss://dxc.hamdata.app/dxcache/socket.io/?EIO=4&transport=websocket"; ws != want {
		t.Fatalf("ws = %q, want %q", ws, want)
	}
	if origin != "https://dxc.hamdata.app" {
		t.Fatalf("origin = %q", origin)
	}

	// http maps to ws and a trailing slash is trimmed before appending the path.
	ws2, _, _ := socketIOURL("http://localhost:3000/")
	if want := "ws://localhost:3000/socket.io/?EIO=4&transport=websocket"; ws2 != want {
		t.Fatalf("ws2 = %q, want %q", ws2, want)
	}
}
