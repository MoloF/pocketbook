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
	Ports      map[string]int `yaml:"ports"`
}

func (w workload) replicas() int {
	return max(w.Replicas, 1)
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

// A Go service runs with GOMEMLIMIT below the memory limit of its
// container, and every Go service of cmd/ is a release of the stand.
func TestStand_kindGoMemLimit(t *testing.T) {
	releases := readStand(t).Workloads[standNamespace]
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
		var requestsCPU, limitsCPU, requestsMemory, limitsMemory int
		for name, w := range s.Workloads[namespace] {
			n := w.replicas()
			requestsCPU += n * milliCPU(t, w.Requests.CPU)
			limitsCPU += n * milliCPU(t, w.Limits.CPU)
			requestsMemory += n * mebibytes(t, w.Requests.Memory)
			limitsMemory += n * mebibytes(t, w.Limits.Memory)
			if milliCPU(t, w.Limits.CPU) > milliCPU(t, budget.ContainerMax.CPU) || mebibytes(t, w.Limits.Memory) > mebibytes(t, budget.ContainerMax.Memory) {
				t.Errorf("%s/%s states %v, more than a container of the namespace may, %+v", namespace, name, w.Limits, budget.ContainerMax)
			}
		}
		for _, sum := range []struct {
			what       string
			got, quota int
		}{
			{"requests of CPU, millicores", requestsCPU, milliCPU(t, budget.Quota.RequestsCPU)},
			{"limits of CPU, millicores", limitsCPU, milliCPU(t, budget.Quota.LimitsCPU)},
			{"requests of memory, MiB", requestsMemory, mebibytes(t, budget.Quota.RequestsMemory)},
			{"limits of memory, MiB", limitsMemory, mebibytes(t, budget.Quota.LimitsMemory)},
		} {
			if sum.got > sum.quota {
				t.Errorf("%s: the %s come to %d, the quota is %d", namespace, sum.what, sum.got, sum.quota)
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
	assigned := regexp.MustCompile(`(?i)\b(password|secret|token)\s*[:=]\s*"[^"$]`)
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
			if match := assigned.FindString(content); match != "" {
				t.Errorf("%s writes a secret as a value: %s", path, match)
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
