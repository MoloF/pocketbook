package chain

import (
	"strings"
	"testing"

	"github.com/MoloF/pocketbook/load/soak/measure"
	"github.com/MoloF/pocketbook/load/soak/soaktest"
)

// wallet-service gets its own two connection strings and none of the
// others: the harness's own, the console's and both Redis passwords are of
// no use to it.
func TestServiceEnv_otherSecretsStayOut(t *testing.T) {
	t.Setenv(ServiceDSNVariable, "postgres://wallet:from-make@db/wallet")
	t.Setenv(WorkerDSNVariable, "postgres://wallet:from-make@db/wallet_worker")
	t.Setenv(LoadDSNVariable, "postgres://wallet:secret@db/wallet_load")
	t.Setenv(measure.StatsDSNVariable, "postgres://pgbouncer_stats:secret@db/pgbouncer")
	t.Setenv(LineRedisPasswordVariable, soaktest.PasswordOfTheTest)
	t.Setenv(measure.RedisPasswordVariable, soaktest.PasswordOfTheTest)

	env := ServiceEnv(Config{ServiceDSN: "postgres://wallet:given@db/wallet", WorkerDSN: "postgres://wallet:given@db/wallet_worker"})
	got := map[string][]string{}
	for _, entry := range env {
		name, value, _ := strings.Cut(entry, "=")
		switch name {
		case LoadDSNVariable, measure.StatsDSNVariable, LineRedisPasswordVariable, measure.RedisPasswordVariable:
			t.Errorf("the service gets %s", name)
		case ServiceDSNVariable, WorkerDSNVariable:
			got[name] = append(got[name], value)
		}
	}
	// Of two values for one variable the later wins: the one of the config.
	for name, want := range map[string]string{
		ServiceDSNVariable: "postgres://wallet:given@db/wallet",
		WorkerDSNVariable:  "postgres://wallet:given@db/wallet_worker",
	} {
		if values := got[name]; len(values) == 0 || values[len(values)-1] != want {
			t.Errorf("the service gets %s = %q, want the one of the config last", name, values)
		}
	}
}
