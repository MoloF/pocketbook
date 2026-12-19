package standtest

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// The kind stand is described once, in infra/stand.yaml, and runs the files
// of the compose stand. These tests hold the table to those files and to
// itself, without a cluster.

const (
	standFile       = "../../infra/stand.yaml"
	dockerFile      = "../../Dockerfile"
	goModFile       = "../../go.mod"
	nvmrcFile       = "../../web/.nvmrc"
	kindInfraDir    = "../../infra"
	serviceChartDir = "../../deploy/helm/service"
	commandsDir     = "../../cmd"
	standNamespace  = "pocketbook"
	kafkaModuleFile = "../../infra/modules/kafka/main.tf"
	collectorFile   = "../../deploy/compose/otel-collector.yaml"
	limiterFile     = "../../deploy/kind/otel-collector/memory-limiter.yaml"
)

// stand is infra/stand.yaml.
type stand struct {
	Namespaces map[string]struct {
		Quota struct {
			RequestsCPU    string `yaml:"requests_cpu"`
			RequestsMemory string `yaml:"requests_memory"`
			LimitsCPU      string `yaml:"limits_cpu"`
			LimitsMemory   string `yaml:"limits_memory"`
		} `yaml:"quota"`
		ContainerMax struct {
			CPU    string `yaml:"cpu"`
			Memory string `yaml:"memory"`
		} `yaml:"container_max"`
	} `yaml:"namespaces"`
	Node struct {
		CPU    string `yaml:"cpu"`
		Memory string `yaml:"memory"`
		System struct {
			Requests   resources `yaml:"requests"`
			WorkingSet string    `yaml:"working_set"`
		} `yaml:"system"`
	} `yaml:"node"`
	Workloads map[string]map[string]workload `yaml:"workloads"`
	Kafka     struct {
		Partitions int32                        `yaml:"partitions"`
		Topics     map[string]map[string]string `yaml:"topics"`
		Users      map[string]kafkaUser         `yaml:"users"`
	} `yaml:"kafka"`
	Postgres struct {
		MaxConnections               int `yaml:"max_connections"`
		SuperuserReservedConnections int `yaml:"superuser_reserved_connections"`
		Roles                        map[string]struct {
			ConnectionLimit int      `yaml:"connection_limit"`
			Schemas         []string `yaml:"schemas"`
		} `yaml:"roles"`
	} `yaml:"postgres"`
}

type resources struct {
	CPU    string `yaml:"cpu"`
	Memory string `yaml:"memory"`
}

type workload struct {
	Requests   resources      `yaml:"requests"`
	Limits     resources      `yaml:"limits"`
	GoMemLimit string         `yaml:"gomemlimit"`
	Replicas   int            `yaml:"replicas"`
	Containers int            `yaml:"containers"`
	Pod        string         `yaml:"pod"`
	Rolls      bool           `yaml:"rolls"`
	Ports      map[string]int `yaml:"ports"`
}

// count is how many containers of the row the namespace runs at most.
func (w workload) count() int {
	return max(w.Replicas, 1) * max(w.Containers, 1)
}

type kafkaUser struct {
	Write         []string `yaml:"write"`
	Read          []string `yaml:"read"`
	ReadAll       bool     `yaml:"read_all"`
	Groups        []string `yaml:"groups"`
	GroupPrefixes []string `yaml:"group_prefixes"`
}

func readStand(t *testing.T) stand {
	t.Helper()
	var s stand
	if err := yaml.Unmarshal([]byte(readFile(t, standFile)), &s); err != nil {
		t.Fatalf("%s: %v", standFile, err)
	}
	return s
}

// The topics of the kind stand are those of deploy/compose/kafka/topics.sh,
// with its partitions and settings.
func TestStand_kindTopics(t *testing.T) {
	declared := readDeclaration(t)
	kafka := readStand(t).Kafka
	if kafka.Partitions != declared.partitions {
		t.Errorf("%s gives a topic %d partitions, topics.sh %d", standFile, kafka.Partitions, declared.partitions)
	}
	if !maps.EqualFunc(kafka.Topics, declared.topics, maps.Equal) {
		t.Errorf("the topics of %s differ from those of topics.sh:\n%v\n%v", standFile, kafka.Topics, declared.topics)
	}
}

// A service's user writes the topics of its events and the dead-letter
// topics of what it reads, and reads only topics of the table: one writer
// per topic of events, no pattern, and the reading of everything for the
// account of the stand alone.
func TestStand_kindKafkaUsers(t *testing.T) {
	kafka := readStand(t).Kafka
	writers := map[string][]string{}
	for name, user := range kafka.Users {
		if user.ReadAll && name != "stand" {
			t.Errorf("the user %s reads every topic: only the account of the stand does", name)
		}
		for _, topic := range slices.Concat(user.Write, user.Read) {
			if _, known := kafka.Topics[topic]; !known {
				t.Errorf("the user %s names %q, which is no topic of the table", name, topic)
			}
		}
		for _, topic := range user.Write {
			writers[topic] = append(writers[topic], name)
		}
	}
	for topic, names := range writers {
		source, isDeadLetter := strings.CutSuffix(topic, ".dlq")
		switch {
		case !isDeadLetter && len(names) != 1:
			t.Errorf("%s has the writers %v, want one: the service of its events", topic, names)
		case isDeadLetter:
			for _, name := range names {
				if !slices.Contains(kafka.Users[name].Read, source) {
					t.Errorf("%s writes %s without reading %s", name, topic, source)
				}
			}
		}
	}
	for name, user := range kafka.Users {
		for _, group := range slices.Concat(user.Groups, user.GroupPrefixes) {
			if !strings.HasPrefix(group, name) {
				t.Errorf("the user %s reads in the group %s, which is not its service's", name, group)
			}
		}
	}
}

// A service's user names only topics the code of that service names, a
// dead-letter topic by the topic it holds the letters of: a topic of
// another service is refused to it.
func TestStand_kindKafkaUsersOwnTopics(t *testing.T) {
	kafka := readStand(t).Kafka
	for name, user := range kafka.Users {
		if name == "stand" {
			continue
		}
		own := topicsInCode(t, name, kafka.Topics)
		for _, topic := range slices.Concat(user.Read, user.Write) {
			if !slices.Contains(own, strings.TrimSuffix(topic, ".dlq")) {
				t.Errorf("the user %s names %s, which the code of its service does not: it names %v", name, topic, own)
			}
		}
	}
}

// A Go service runs with GOMEMLIMIT below the memory limit of its
// container, and every Go service of cmd/ is a release of the stand. Any
// other row that states a GOMEMLIMIT, Pyroscope's, holds it below its limit
// too.
func TestStand_kindGoMemLimit(t *testing.T) {
	s := readStand(t)
	for namespace, rows := range s.Workloads {
		for name, w := range rows {
			if w.GoMemLimit != "" && mebibytes(t, strings.TrimSuffix(w.GoMemLimit, "B")) >= mebibytes(t, w.Limits.Memory) {
				t.Errorf("%s/%s: GOMEMLIMIT %s, want it below the limit %s", namespace, name, w.GoMemLimit, w.Limits.Memory)
			}
		}
	}
	releases := s.Workloads[standNamespace]
	entries, err := os.ReadDir(commandsDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		// The tool of the dead letters runs on the machine, not in the stand.
		if !entry.IsDir() || entry.Name() == "dlq" {
			continue
		}
		release, found := releases[entry.Name()]
		if !found {
			t.Errorf("cmd/%s is no release of the stand", entry.Name())
			continue
		}
		limit := mebibytes(t, release.Limits.Memory)
		soft := mebibytes(t, strings.TrimSuffix(release.GoMemLimit, "B"))
		if release.GoMemLimit == "" || soft >= limit {
			t.Errorf("%s: GOMEMLIMIT %q, want one below the limit %s", entry.Name(), release.GoMemLimit, release.Limits.Memory)
		}
	}
}

// What the containers of a namespace ask for, at the most replicas the
// stand runs, fits into its quota, and no container states more than the
// namespace lets one.
func TestStand_kindQuotas(t *testing.T) {
	s := readStand(t)
	for namespace, budget := range s.Namespaces {
		rows := s.Workloads[namespace]
		var total, surge [4]int
		for name, w := range rows {
			total = add(total, w.count(), quantities(t, w))
			if milliCPU(t, w.Limits.CPU) > milliCPU(t, budget.ContainerMax.CPU) || mebibytes(t, w.Limits.Memory) > mebibytes(t, budget.ContainerMax.Memory) {
				t.Errorf("%s/%s states %v, more than a container of the namespace may, %+v", namespace, name, w.Limits, budget.ContainerMax)
			}
			if _, found := rows[w.Pod]; w.Pod != "" && !found {
				t.Errorf("%s/%s names the pod of %q, which the namespace has no row for", namespace, name, w.Pod)
			}
			if w.Rolls {
				surge = largest(surge, podOf(t, rows, name))
			}
		}
		total = add(total, 1, surge)
		for i, quota := range []int{
			milliCPU(t, budget.Quota.RequestsCPU), milliCPU(t, budget.Quota.LimitsCPU),
			mebibytes(t, budget.Quota.RequestsMemory), mebibytes(t, budget.Quota.LimitsMemory),
		} {
			if total[i] > quota {
				t.Errorf("%s: the %s come to %d with one more pod that rolls, the quota is %d", namespace, quantityNames[i], total[i], quota)
			}
		}
	}
	if _, found := s.Workloads[standNamespace]; !found {
		t.Errorf("%s has no workloads of the namespace %s", standFile, standNamespace)
	}
}

// The roles of the kind stand have the connection limits and schemas of
// deploy/compose/postgres/init.sh, and the server the connections of
// compose.yaml.
func TestStand_kindPostgresRoles(t *testing.T) {
	postgres := readStand(t).Postgres
	script := readFile(t, initScriptFile)
	created := regexp.MustCompile(`CREATE ROLE (\w+) LOGIN PASSWORD :'\w+' CONNECTION LIMIT (\d+);`).FindAllStringSubmatch(script, -1)
	if len(created) != len(postgres.Roles) {
		t.Errorf("init.sh creates %d roles, %s has %d", len(created), standFile, len(postgres.Roles))
	}
	for _, role := range created {
		limit, _ := strconv.Atoi(role[2])
		if got := postgres.Roles[role[1]].ConnectionLimit; got != limit {
			t.Errorf("the role %s: CONNECTION LIMIT %d in init.sh, %d in %s", role[1], limit, got, standFile)
		}
	}
	for name, role := range postgres.Roles {
		for _, schema := range role.Schemas {
			if !strings.Contains(script, "CREATE SCHEMA "+schema+" AUTHORIZATION "+name+";") {
				t.Errorf("init.sh does not give the schema %s to the role %s", schema, name)
			}
		}
	}
	command := fmt.Sprintf(`"max_connections=%d", "-c", "superuser_reserved_connections=%d"`, postgres.MaxConnections, postgres.SuperuserReservedConnections)
	if !strings.Contains(readCompose(t), command) {
		t.Errorf("compose.yaml does not start PostgreSQL with %s", command)
	}
}

// web-proxy of the kind stand reaches the Services of the releases at ports
// they publish.
func TestStand_kindUpstreams(t *testing.T) {
	releases := readStand(t).Workloads[standNamespace]
	upstreams := upstreamsIn(readFile(t, kindUpstreamsFile))
	if len(upstreams) == 0 {
		t.Fatalf("%s declares no upstream", kindUpstreamsFile)
	}
	for name, u := range upstreams {
		port, _ := strconv.Atoi(u.port)
		if !slices.Contains(slices.Collect(maps.Values(releases[u.host].Ports)), port) {
			t.Errorf("the upstream %s is at %s:%s, which no release publishes", name, u.host, u.port)
		}
	}
}

// The images of the Dockerfile are built on the Go of go.mod, the Node of
// web/.nvmrc and the nginx of the compose stand.
func TestStand_dockerfileVersions(t *testing.T) {
	dockerfile := readFile(t, dockerFile)
	goVersion := regexp.MustCompile(`(?m)^go (\S+)$`).FindStringSubmatch(readFile(t, goModFile))
	nginx := regexp.MustCompile(`(?m)^    image: (nginx:\S+)$`).FindStringSubmatch(readCompose(t))
	if goVersion == nil || nginx == nil {
		t.Fatal("go.mod names no Go, or compose.yaml no nginx")
	}
	for _, want := range []string{
		"ARG GO_IMAGE=golang:" + goVersion[1] + "-",
		"ARG NODE_IMAGE=node:" + strings.TrimSpace(readFile(t, nvmrcFile)) + "-",
		"ARG NGINX_IMAGE=" + nginx[1] + "@",
	} {
		if !strings.Contains(dockerfile, want) {
			t.Errorf("the Dockerfile has no %q", want)
		}
	}
}

// No file of the Terraform of the stand or of its chart writes a password,
// a secret or a token as a value: they come from .env. Nor does any of them
// hold a value .env.example gives a secret.
func TestStand_kindNoSecrets(t *testing.T) {
	// A secret as a value: WALLET_POSTGRES_PASSWORD = "…", a client_secret:
	// "…", a default that is not empty on a variable named after a secret, a
	// variable of a container named after a secret with a value of its own,
	// or the same in YAML without quotes.
	assigned := regexp.MustCompile(`(?i)(password|secret|token|_key|_dsn)"?\s*[:=]\s*"[^"$]`)
	defaulted := regexp.MustCompile(`(?is)variable "\w*(password|secret|key|token)\w*" \{[^}]*\bdefault\s*=\s*(?:"[^"]|\{\s*[^}\s]|\[\s*[^\]\s])`)
	containerEnv := regexp.MustCompile(`(?i)name:\s*"?[A-Z_]*(PASSWORD|SECRET|_KEY|_DSN|TOKEN)"?\s*\n\s*value:\s*\S`)
	// An unquoted value of YAML of eight signs or more, so that
	// automountServiceAccountToken: false stays out.
	unquoted := regexp.MustCompile(`(?im)^[ \t-]*\w*(password|secret|token|_key|_dsn):[ \t]+[^\s"'{$|>&*#][^\s#]{7,}`)
	// A value of .env.example as a whole token: pgbouncer_stats is a
	// password there and a part of the name pgbouncer_stats_password here.
	var secrets []*regexp.Regexp
	for variable, value := range parseEnvExample(readFile(t, envExampleFile)) {
		if regexp.MustCompile(`PASSWORD|SECRET|_KEY$|DSN$`).MatchString(variable) && len(value) >= 12 {
			secrets = append(secrets, regexp.MustCompile(`(^|[^\w-])`+regexp.QuoteMeta(value)+`([^\w-]|$)`))
		}
	}
	for _, dir := range []string{kindInfraDir, serviceChartDir} {
		err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !slices.Contains([]string{".tf", ".yaml", ".tpl"}, filepath.Ext(path)) {
				return err
			}
			content := readFile(t, path)
			for _, pattern := range []*regexp.Regexp{assigned, defaulted, containerEnv, unquoted} {
				if match := pattern.FindString(content); match != "" {
					t.Errorf("%s writes a secret as a value: %s", path, match)
				}
			}
			for _, secret := range secrets {
				if secret.MatchString(content) {
					t.Errorf("%s holds a secret of .env.example", path)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// quantityNames name the four sums of a quota, in the order quantities
// gives them.
var quantityNames = [4]string{"requests of CPU, millicores", "limits of CPU, millicores", "requests of memory, MiB", "limits of memory, MiB"}

// quantities returns what one container of the row states: the requests and
// limits of CPU in millicores, then those of memory in MiB.
func quantities(t *testing.T, w workload) [4]int {
	t.Helper()
	return [4]int{milliCPU(t, w.Requests.CPU), milliCPU(t, w.Limits.CPU), mebibytes(t, w.Requests.Memory), mebibytes(t, w.Limits.Memory)}
}

// podOf returns what one pod of the row name states: the row and the rows
// that name it as their pod.
func podOf(t *testing.T, rows map[string]workload, name string) [4]int {
	t.Helper()
	pod := quantities(t, rows[name])
	for _, other := range rows {
		if other.Pod == name {
			pod = add(pod, max(other.Containers, 1), quantities(t, other))
		}
	}
	return pod
}

// largest returns, quantity by quantity, the larger of a and b.
func largest(a, b [4]int) [4]int {
	for i := range a {
		a[i] = max(a[i], b[i])
	}
	return a
}

// add returns sum with n times each of the quantities q.
func add(sum [4]int, n int, q [4]int) [4]int {
	for i := range sum {
		sum[i] += n * q[i]
	}
	return sum
}

// milliCPU reads a quantity of CPU, "250m" or "2", in millicores.
func milliCPU(t *testing.T, quantity string) int {
	t.Helper()
	if milli, found := strings.CutSuffix(quantity, "m"); found {
		return atoi(t, milli)
	}
	return 1000 * atoi(t, quantity)
}

// mebibytes reads a quantity of memory, "320Mi" or "1Gi", in MiB.
func mebibytes(t *testing.T, quantity string) int {
	t.Helper()
	if gibibytes, found := strings.CutSuffix(quantity, "Gi"); found {
		return 1024 * atoi(t, gibibytes)
	}
	mib, found := strings.CutSuffix(quantity, "Mi")
	if !found {
		t.Fatalf("%q is no quantity of memory in Mi or Gi", quantity)
	}
	return atoi(t, mib)
}

func atoi(t *testing.T, number string) int {
	t.Helper()
	n, err := strconv.Atoi(number)
	if err != nil {
		t.Fatalf("%q is no whole number", number)
	}
	return n
}

// The broker of the kind stand keeps its records as long as the compose
// stand's, and rolls its segments as often.
func TestStand_kindKafkaRetention(t *testing.T) {
	compose := readCompose(t)
	module := readFile(t, kafkaModuleFile)
	for variable, setting := range map[string]string{"KAFKA_LOG_RETENTION_MS": "log.retention.ms", "KAFKA_LOG_ROLL_MS": "log.roll.ms"} {
		want := regexp.MustCompile(variable + `: (\d+)`).FindStringSubmatch(compose)
		got := regexp.MustCompile(`"` + regexp.QuoteMeta(setting) + `"\s*=\s*(\d+)`).FindStringSubmatch(module)
		if want == nil || got == nil || got[1] != want[1] {
			t.Errorf("%s of the kind broker is %v, compose sets %s to %v", setting, got, variable, want)
		}
	}
}

// topicsInCode returns the topics of the table whose names the code of the
// service writes as literals, its tests aside: the topics it reads and
// writes.
func topicsInCode(t *testing.T, service string, table map[string]map[string]string) []string {
	t.Helper()
	dir := "../../internal/" + strings.ReplaceAll(service, "feed-simulator", "feedsim")
	literal := regexp.MustCompile(`"([a-z]+\.[a-z]+(?:\.dlq)?)"`)
	var topics []string
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		for _, match := range literal.FindAllStringSubmatch(readFile(t, path), -1) {
			if _, known := table[match[1]]; known && !slices.Contains(topics, match[1]) {
				topics = append(topics, match[1])
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return topics
}

// The limiter of memory the kind stand lays over the Collector's file comes
// first in every pipeline, before the processors of the compose stand,
// which the overlay names again because a list of it replaces the other.
func TestStand_kindCollectorLimiter(t *testing.T) {
	type config struct {
		Service struct {
			Pipelines map[string]struct {
				Processors []string `yaml:"processors"`
			} `yaml:"pipelines"`
		} `yaml:"service"`
	}
	var compose, overlay config
	for file, into := range map[string]*config{collectorFile: &compose, limiterFile: &overlay} {
		if err := yaml.Unmarshal([]byte(readFile(t, file)), into); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
	}
	if len(overlay.Service.Pipelines) != len(compose.Service.Pipelines) {
		t.Errorf("%s has %d pipelines, the compose stand %d", limiterFile, len(overlay.Service.Pipelines), len(compose.Service.Pipelines))
	}
	for name, pipeline := range compose.Service.Pipelines {
		want := slices.Concat([]string{"memory_limiter"}, pipeline.Processors)
		if got := overlay.Service.Pipelines[name].Processors; !slices.Equal(got, want) {
			t.Errorf("the pipeline %s on kind runs %v, want %v", name, got, want)
		}
	}
}
