package soaktest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	linev1 "github.com/MoloF/pocketbook/gen/pocketbook/line/v1"
	"github.com/MoloF/pocketbook/pkg/standtest"
)

// PasswordOfTheTest is a password no account of the stand has.
const PasswordOfTheTest = "pa55word-of-the-test"

// AdminScan stands in for the key count the harness runs inside the stand's
// Redis container: the live keys, counted by SCAN as the admin user and
// printed as wc prints them.
func AdminScan(t testing.TB, stand *standtest.Stand) func(context.Context) ([]byte, error) {
	admin := redis.NewClient(&redis.Options{Addr: stand.RedisAddr(t), Username: "admin", Password: stand.RedisPassword(t, "admin")})
	t.Cleanup(func() { _ = admin.Close() })
	return func(ctx context.Context) ([]byte, error) {
		count := 0
		keys := admin.Scan(ctx, 0, "", 1000).Iterator()
		for range keys.Vals(ctx) {
			count++
		}
		return []byte(fmt.Sprintf("%7d\n", count)), keys.Err()
	}
}

// WriteCatalog puts the catalog entries into the stand's Redis as
// line-service writes them: a key per match, and the match index.
func WriteCatalog(t testing.TB, stand *standtest.Stand, entries ...*linev1.CatalogEvent) {
	t.Helper()
	client := redis.NewClient(&redis.Options{
		Addr: stand.RedisAddr(t), Username: "line", Password: stand.RedisPassword(t, "line"),
		PoolSize: 1, DisableIdentity: true,
	})
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	index := &linev1.CatalogIndex{}
	for _, entry := range entries {
		index.EventIds = append(index.EventIds, entry.GetEventId())
		value, err := proto.Marshal(entry)
		if err != nil {
			t.Fatal(err)
		}
		if err := client.Set(ctx, "catalog:event:"+entry.GetEventId(), value, 0).Err(); err != nil {
			t.Fatalf("write the entry of the match %s: %v", entry.GetEventId(), err)
		}
	}
	value, err := proto.Marshal(index)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, "catalog:events", value, 0).Err(); err != nil {
		t.Fatalf("write the index of the catalog: %v", err)
	}
}
