package dxcluster

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// Elector decides whether this node should hold the single upstream connection.
// In single-instance mode there is only ever one node, so it always leads; in
// cluster mode the nodes negotiate a single leader via Redis and fail over
// automatically when the leader disappears.
type Elector interface {
	// Run campaigns for (and maintains) leadership until ctx is cancelled.
	Run(ctx context.Context)
	// IsLeader reports the current leadership state. Cheap; safe to poll.
	IsLeader() bool
}

// AlwaysLeader is the single-instance elector: this is the only node, so it
// always leads.
type AlwaysLeader struct{}

func (AlwaysLeader) Run(context.Context) {}
func (AlwaysLeader) IsLeader() bool      { return true }

const (
	leaderKey     = "wavelog:dxcluster:leader"
	leaderTTL     = 12 * time.Second
	leaderRefresh = 4 * time.Second // must be well under leaderTTL
)

// acquireScript atomically takes leadership if the key is free, or refreshes it
// if we already hold it. Returns 1 when we are the leader afterwards, else 0.
// Doing it in one round-trip avoids the classic check-then-set race where two
// nodes both believe they won.
var acquireScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if cur == false or cur == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
  return 1
end
return 0
`)

// releaseScript deletes the key only if we still own it, so a node that lost
// leadership never deletes the new leader's claim.
var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)

// RedisElector runs leader election over a single Redis key with a TTL. The
// leader refreshes the key on an interval; if it dies, the key expires and a
// follower's next campaign wins. Failover takes at most leaderTTL.
type RedisElector struct {
	client *redis.Client
	id     string
	leader atomic.Bool
}

// NewRedisElector builds an elector with a fresh unique node id.
func NewRedisElector(client *redis.Client) *RedisElector {
	id := make([]byte, 8)
	rand.Read(id)
	return &RedisElector{client: client, id: hex.EncodeToString(id)}
}

func (e *RedisElector) IsLeader() bool { return e.leader.Load() }

func (e *RedisElector) Run(ctx context.Context) {
	ttlMillis := int(leaderTTL / time.Millisecond)
	e.campaign(ctx, ttlMillis) // attempt immediately so startup isn't delayed

	ticker := time.NewTicker(leaderRefresh)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			// Release on graceful shutdown so a successor can take over at once
			// instead of waiting for the TTL to lapse.
			if e.leader.Load() {
				rctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				releaseScript.Run(rctx, e.client, []string{leaderKey}, e.id)
				cancel()
			}
			return
		case <-ticker.C:
			e.campaign(ctx, ttlMillis)
		}
	}
}

func (e *RedisElector) campaign(ctx context.Context, ttlMillis int) {
	res, err := acquireScript.Run(ctx, e.client, []string{leaderKey}, e.id, ttlMillis).Int()
	if err != nil {
		// On a Redis hiccup, step down rather than risk two leaders.
		if e.leader.Swap(false) {
			log.Printf("dxcluster: stepping down (redis error: %v)", err)
		}
		return
	}
	now := res == 1
	if now && !e.leader.Swap(true) {
		log.Printf("dxcluster: became leader (node %s)", e.id)
	} else if !now && e.leader.Swap(false) {
		log.Printf("dxcluster: no longer leader (node %s)", e.id)
	}
}
