package measure

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// The catalog the harness reads is the one line-service wrote: the index
// names the matches and the entries carry their markets.
func TestRedis_catalog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	theStand.FlushRedis(ctx, t)

	harnessRedis, err := OpenRedis(ctx, RedisConfig{
		Addr: theStand.RedisAddr(t), User: "line_load", Keys: soaktest.AdminScan(t, theStand),
		Password: theStand.RedisPassword(t, "line_load"), PoolSize: 2,
	})
	if err != nil {
		t.Fatalf("openRedis: %v", err)
	}
	defer harnessRedis.Close()

	t.Run("no catalog at all is no match", func(t *testing.T) {
		got, err := harnessRedis.Catalog(ctx)
		if err != nil || len(got) != 0 {
			t.Errorf("catalog = %v, %v; want nothing and no error", got, err)
		}
	})

	t.Run("the matches of the index with their markets", func(t *testing.T) {
		want := map[string]CatalogMatch{
			"e1": {
				"m1": {Status: open, Selections: []string{"s1", "s2"}},
				"m2": {Status: closed, Selections: []string{"s3"}},
			},
			"e2": {"m1": {Status: suspended, Selections: []string{"s4"}}},
		}
		soaktest.WriteCatalog(t, theStand, catalogEntries(want)...)
		got, err := harnessRedis.Catalog(ctx)
		if err != nil {
			t.Fatalf("catalog: %v", err)
		}
		if len(got) != len(want) {
			t.Fatalf("catalog = %v, want %v", got, want)
		}
		if mismatches := CompareCatalogs(want, got); len(mismatches) != 0 {
			t.Errorf("the catalog read back differs: %v", mismatches)
		}
	})

	// The two matches of the catalog above, its index, and two names of
	// the history: the keys beside the catalog are the names.
	t.Run("the keys beside the catalog", func(t *testing.T) {
		admin := redis.NewClient(&redis.Options{
			Addr: theStand.RedisAddr(t), Username: "admin", Password: theStand.RedisPassword(t, "admin"),
		})
		defer func() { _ = admin.Close() }()
		for _, key := range []string{"catalog:selection:s1", "catalog:event-name:e1"} {
			if err := admin.Set(ctx, key, "a name", time.Hour).Err(); err != nil {
				t.Fatal(err)
			}
		}
		got, err := harnessRedis.KeysBesideTheCatalog(ctx)
		if err != nil || got != 2 {
			t.Errorf("keysBesideTheCatalog = %v, %v; want the 2 names", got, err)
		}
	})

	t.Run("the memory of the server is a number of bytes", func(t *testing.T) {
		used, err := harnessRedis.UsedMemory(ctx)
		if err != nil {
			t.Fatalf("usedMemory: %v", err)
		}
		if used <= 0 || used > 4*1024*MiB {
			t.Errorf("used_memory = %v bytes, want a sensible number", used)
		}
	})
}

// The user of the harness may read the catalog and ask INFO, and nothing
// else: a password that is wrong is a refusal before anything is started.
func TestOpenRedis_wrongPassword(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	_, err := OpenRedis(ctx, RedisConfig{
		Addr: theStand.RedisAddr(t), User: "line_load", Keys: soaktest.AdminScan(t, theStand),
		Password: soaktest.PasswordOfTheTest, PoolSize: 2,
	})
	if err == nil {
		t.Fatal("openRedis succeeded with a password that is not the user's, want an error")
	}
	if strings.Contains(err.Error(), soaktest.PasswordOfTheTest) {
		t.Errorf("the error shows the password: %q", err)
	}
	if !strings.Contains(err.Error(), RedisPasswordVariable) {
		t.Errorf("the error = %q, want it to name %s", err, RedisPasswordVariable)
	}
}

// used_memory is read out of the lines of INFO.
func TestUsedMemoryOf(t *testing.T) {
	tests := []struct {
		name    string
		info    string
		want    float64
		wantErr bool
	}{
		{
			name: "the section of the memory",
			info: "# Memory\r\nused_memory:1048576\r\nused_memory_human:1.00M\r\nmaxmemory:0\r\n",
			want: 1048576,
		},
		{name: "one line", info: "used_memory:42", want: 42},
		{name: "no used_memory", info: "# Memory\r\nmaxmemory:0\r\n", wantErr: true},
		{name: "a value that is not a number", info: "used_memory:plenty\r\n", wantErr: true},
		{name: "nothing at all", info: "", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := usedMemoryOf(tt.info)
			if (err != nil) != tt.wantErr {
				t.Fatalf("usedMemoryOf error = %v, want an error: %v", err, tt.wantErr)
			}
			if err == nil && got != tt.want {
				t.Errorf("usedMemoryOf = %v, want %v", got, tt.want)
			}
		})
	}
}

// catalogEntries is the catalog as line-service writes it to Redis.
func catalogEntries(catalog map[string]CatalogMatch) []*linev1.CatalogEvent {
	entries := make([]*linev1.CatalogEvent, 0, len(catalog))
	for id, match := range catalog {
		entry := &linev1.CatalogEvent{EventId: id}
		for marketID, market := range match {
			entry.Markets = append(entry.Markets, &linev1.CatalogEvent_Market{
				MarketId: marketID, Status: market.Status, SelectionIds: market.Selections,
			})
		}
		entries = append(entries, entry)
	}
	return entries
}
