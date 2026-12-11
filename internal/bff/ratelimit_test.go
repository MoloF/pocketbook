package bff

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// The limit counts every player on its own: a noisy player gets 429 from its
// 21st request of a second, while another player of the same brand is served
// in that same second. A counter lives two seconds at the most, so the
// counters in Redis do not pile up with the players and the seconds, and
// the next second starts from zero.
func TestTheLimitOfOnePlayerLeavesTheOthersAlone(t *testing.T) {
	b := newBFF(t, options{})
	ctx := context.Background()
	var clock atomic.Pointer[time.Time]
	clock.Store(&b.now)
	b.api.limiter.now = func() time.Time { return *clock.Load() }

	noisy, quiet := player(b.now), player(b.now)
	noisyToken, quietToken := noisy.sign(t), quiet.sign(t)
	balance := func(token string) int {
		t.Helper()
		status, _ := b.do(t, request{method: http.MethodGet, path: "/balance", token: token})
		return status
	}

	for i := 1; i <= 25; i++ {
		want := http.StatusOK
		if i > 20 {
			want = http.StatusTooManyRequests
		}
		if got := balance(noisyToken); got != want {
			t.Fatalf("request %d of the noisy player: status %d, want %d", i, got, want)
		}
	}
	for i := 1; i <= 20; i++ {
		if got := balance(quietToken); got != http.StatusOK {
			t.Fatalf("request %d of another player in the same second: status %d, want 200: the noisy player used up its limit", i, got)
		}
	}

	admin := adminRedis(t)
	keys, err := admin.Keys(ctx, rateLimitPrefix+"*").Result()
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 {
		t.Fatalf("the counters in Redis are %v, want one for each of the two players", keys)
	}
	for _, key := range keys {
		ttl, err := admin.PTTL(ctx, key).Result()
		if err != nil {
			t.Fatal(err)
		}
		if ttl <= 0 || ttl > rateLimitTTL {
			t.Errorf("the counter %s expires in %s, want within %s: a counter without an expiry stays in Redis for ever", key, ttl, rateLimitTTL)
		}
	}

	next := b.now.Add(time.Second)
	clock.Store(&next)
	if got := balance(noisyToken); got != http.StatusOK {
		t.Errorf("the first request of the noisy player in the next second: status %d, want 200", got)
	}

	// The counters of the first second are gone once their expiry is over.
	deadline := time.Now().Add(5 * time.Second)
	for {
		left, err := admin.Exists(ctx, keys...).Result()
		if err != nil {
			t.Fatal(err)
		}
		if left == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d counters of the first second are still in Redis 5 s later", left)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// adminRedis is a client of the Redis of the stand as the user admin of
// the tests, which may read any key.
func adminRedis(t *testing.T) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr: theStand.RedisAddr(t), Username: "admin", Password: theStand.RedisPassword(t, "admin"),
		DisableIdentity: true, MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	t.Cleanup(func() { _ = client.Close() })
	return client
}
