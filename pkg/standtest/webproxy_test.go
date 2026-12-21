package standtest

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// nginxFile is the stand's proxy, from this package's directory, and the
// upstreams it includes on the compose stand and on the kind stand.
const (
	nginxFile            = "../../deploy/compose/web-proxy/nginx.conf"
	composeUpstreamsFile = "../../deploy/compose/web-proxy/upstreams.conf"
	kindUpstreamsFile    = "../../deploy/kind/web-proxy/upstreams.conf"
)

// connectTimeout is how long the proxy may take to open a connection to BFF
// or realtime-service: a Service with no pod in kind answers no RST, and
// nginx's own 60 s would hold a client, or a reconnect, that long.
const connectTimeout = 2 * time.Second

// proxyLimits are the numbers of the services the proxy's settings answer
// to, from .env.example: the WebSockets of realtime-service, and how long
// BFF may take to answer.
type proxyLimits struct {
	webSockets int
	bffWrite   time.Duration
}

// checkProxyConfig returns every web-proxy configuration rule broken, or
// nil: X-Forwarded-For is set to the connection's address wherever a header
// is set, never appended to; the log names no query string, cookie,
// Authorization or forwarded address; the error log, whose lines quote the
// whole request line, is kept to critical ones; a request to BFF ends soon
// after BFF's own deadline and is never sent twice once it was sent; and a
// WebSocket to a realtime-service with no pod fails as soon.
func checkProxyConfig(conf string, limits proxyLimits) error {
	var problems []error
	problem := func(format string, args ...any) {
		problems = append(problems, fmt.Errorf(format, args...))
	}
	var lines []string
	for _, line := range strings.Split(conf, "\n") {
		if code, _, _ := strings.Cut(line, "#"); strings.TrimSpace(code) != "" {
			lines = append(lines, strings.TrimSpace(code))
		}
	}
	code := strings.Join(lines, "\n")

	if strings.Contains(code, "$proxy_add_x_forwarded_for") {
		problem("the proxy appends to X-Forwarded-For: a client names any address to the limit of BFF")
	}
	// A block that sets an upstream header sets all of them: nginx inherits
	// none from above into a block that sets one.
	sets := regexp.MustCompile(`(?m)^proxy_set_header (\S+) (.+);$`).FindAllStringSubmatch(code, -1)
	forwarded := 0
	for _, set := range sets {
		if set[1] == "X-Forwarded-For" {
			forwarded++
			if set[2] != "$remote_addr" {
				problem("X-Forwarded-For is set to %s, want $remote_addr", set[2])
			}
		}
	}
	hosts := strings.Count(code, "proxy_set_header Host ")
	if forwarded == 0 || forwarded != hosts {
		problem("X-Forwarded-For is set in %d blocks and Host in %d: a block that sets a header inherits none", forwarded, hosts)
	}

	format := regexp.MustCompile(`(?s)log_format \S+ (.*?);`).FindStringSubmatch(code)
	if format == nil {
		problem("no log_format: the default one writes the request line with its query string")
	} else {
		for _, variable := range []string{"$request ", "$request\"", "$request_uri", "$args", "$query_string", "$http_cookie", "$http_authorization", "$http_x_forwarded_for", "$cookie_", "$arg_", "$sent_http_set_cookie"} {
			if strings.Contains(format[1], variable) {
				problem("the log writes %s", strings.Trim(variable, ` "`))
			}
		}
	}
	// Every realtime-service WebSocket fits, with its upstream connection,
	// and the worker's descriptors hold its connections.
	connections, files := 0, 0
	_, _ = fmt.Sscanf(regexp.MustCompile(`worker_connections \d+`).FindString(code), "worker_connections %d", &connections)
	_, _ = fmt.Sscanf(regexp.MustCompile(`worker_rlimit_nofile \d+`).FindString(code), "worker_rlimit_nofile %d", &files)
	if connections < 2*limits.webSockets || files < 2*connections || !strings.Contains(code, "worker_processes 1;") {
		problem("one worker of %d connections and %d descriptors, want %d connections at least, twice the WebSockets of realtime-service, and twice as many descriptors", connections, files, 2*limits.webSockets)
	}
	if !strings.Contains(code, "error_log /dev/stderr crit;") {
		problem("the error log is not kept to the critical lines: an error line quotes the request line with the ticket")
	}
	for _, needed := range []string{"location /api/ {\nproxy_pass http://bff/;", "location = /ws {\nproxy_pass http://realtime;", "proxy_set_header Upgrade $http_upgrade;"} {
		if !strings.Contains(code, needed) {
			problem("no %q: /api/ goes to BFF without its prefix, /ws to realtime-service with the upgrade", needed)
		}
	}
	checkBFFLocations(code, limits.bffWrite, problem)
	if socket := regexp.MustCompile(`(?s)location = /ws \{\n(.*?)\}`).FindStringSubmatch(code); socket != nil {
		checkConnect(socket[1], "/ws", problem)
	}
	return errors.Join(problems...)
}

// checkConnect holds a location's connect to connectTimeout. where names the
// location in a problem.
func checkConnect(location, where string, problem func(string, ...any)) {
	set := regexp.MustCompile(`proxy_connect_timeout (\S+);`).FindStringSubmatch(location)
	if set == nil {
		problem("%s has no proxy_connect_timeout: a connection to a Service with no pod takes 60 s to fail", where)
		return
	}
	if timeout, err := time.ParseDuration(set[1]); err != nil || timeout != connectTimeout {
		problem("%s bounds its connect at %s, want %s", where, set[1], connectTimeout)
	}
}

// checkBFFLocations holds every location that proxies to BFF to its
// deadline: a connection kept to a BFF pod that died answers nothing, and a
// request sent on one waits for proxy_read_timeout, so that is just past
// BFF's own deadline, and opening a connection is held to connectTimeout. A
// POST is never passed on once sent: non_idempotent would send a bet, or a
// refresh token that only works once, a second time.
func checkBFFLocations(code string, bffWrite time.Duration, problem func(string, ...any)) {
	locations := regexp.MustCompile(`(?s)location [^{]*\{\nproxy_pass http://bff/;(.*?)\}`).FindAllStringSubmatch(code, -1)
	if len(locations) == 0 || len(locations) != strings.Count(code, "proxy_pass http://bff/") {
		problem("%d locations to BFF read as blocks, of %d", len(locations), strings.Count(code, "proxy_pass http://bff/"))
	}
	for _, location := range locations {
		checkConnect(location[1], "a location to BFF", problem)
		read := regexp.MustCompile(`proxy_read_timeout (\S+);`).FindStringSubmatch(location[1])
		if read == nil {
			problem("a location to BFF has no proxy_read_timeout: a request on a dead connection waits 60 s")
			continue
		}
		timeout, err := time.ParseDuration(read[1])
		if err != nil || timeout <= bffWrite || timeout > bffWrite+5*time.Second {
			problem("a location to BFF waits %s for an answer, want a little past BFF_WRITE_TIMEOUT, %s", read[1], bffWrite)
		}
	}
	if strings.Contains(code, "non_idempotent") {
		problem("the proxy passes a POST on once it was sent: non_idempotent")
	}
}

// The stand's proxy replaces X-Forwarded-For and logs nothing a request
// carries but its method, host and path. Each row breaks one rule in a copy
// of the real file.
func TestStand_webProxy(t *testing.T) {
	conf := readFile(t, nginxFile)
	// The WebSockets one realtime-service holds, all through the proxy.
	limits := proxyLimitsOf(t)
	if err := checkProxyConfig(conf, limits); err != nil {
		t.Fatalf("%s breaks its rules:\n%v", nginxFile, err)
	}
	tests := []struct {
		name, old, new, want string
	}{
		{name: "an appended address", old: "proxy_set_header X-Forwarded-For $remote_addr;\n    proxy_set_header X-Forwarded-Proto", new: "proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;\n    proxy_set_header X-Forwarded-Proto", want: "appends to X-Forwarded-For"},
		{name: "the address of the client passed on", old: "proxy_set_header X-Forwarded-For $remote_addr;\n            proxy_set_header X-Forwarded-Proto", new: "proxy_set_header X-Forwarded-For $http_x_forwarded_for;\n            proxy_set_header X-Forwarded-Proto", want: "X-Forwarded-For is set to $http_x_forwarded_for"},
		{name: "the WebSocket without the header", old: "            proxy_set_header X-Forwarded-For $remote_addr;\n", new: "", want: "X-Forwarded-For is set in 1 blocks and Host in 2"},
		{name: "the query string in the log", old: "$host$uri", new: "$host$request_uri", want: "the log writes $request_uri"},
		{name: "the request line in the log", old: `"$request_method $host$uri $server_protocol"`, new: `"$request"`, want: "the log writes $request"},
		{name: "the cookies in the log", old: "$request_time';", new: "$request_time $http_cookie';", want: "the log writes $http_cookie"},
		{name: "the errors of the upstreams in the log", old: "error_log /dev/stderr crit;", new: "error_log /dev/stderr warn;", want: "the error log is not kept"},
		{name: "the connections of the default", old: "worker_connections 4096;", new: "worker_connections 1024;", want: "one worker of 1024 connections"},
		{name: "the descriptors of the default", old: "worker_rlimit_nofile 8192;", new: "", want: "and 0 descriptors"},
		{name: "a BFF location at the default", old: "            proxy_read_timeout 12s;\n            proxy_next_upstream error timeout;\n        }\n        # The build", new: "            proxy_next_upstream error timeout;\n        }\n        # The build", want: "has no proxy_read_timeout"},
		{name: "a wait as short as BFF's", old: "proxy_read_timeout 12s;\n            proxy_next_upstream error timeout;\n        }\n        location = /ws", new: "proxy_read_timeout 10s;\n            proxy_next_upstream error timeout;\n        }\n        location = /ws", want: "waits 10s for an answer"},
		{name: "a connection without a bound", old: "            proxy_connect_timeout 2s;\n            proxy_read_timeout 12s;\n            proxy_next_upstream error timeout;\n        }\n        location = /ws", new: "            proxy_read_timeout 12s;\n            proxy_next_upstream error timeout;\n        }\n        location = /ws", want: "has no proxy_connect_timeout"},
		{name: "a WebSocket without a connect bound", old: "proxy_pass http://realtime;\n            # Only the connect, as above: a read bound would cut an open socket.\n            proxy_connect_timeout 2s;\n", new: "proxy_pass http://realtime;\n", want: "/ws has no proxy_connect_timeout"},
		{name: "a WebSocket at nginx's connect", old: "an open socket.\n            proxy_connect_timeout 2s;", new: "an open socket.\n            proxy_connect_timeout 60s;", want: "/ws bounds its connect at 60s, want 2s"},
		{name: "a connection bound too long", old: "proxy_connect_timeout 2s;\n            proxy_read_timeout 12s;\n            proxy_next_upstream error timeout;\n        }\n        location = /ws", new: "proxy_connect_timeout 5s;\n            proxy_read_timeout 12s;\n            proxy_next_upstream error timeout;\n        }\n        location = /ws", want: "a location to BFF bounds its connect at 5s, want 2s"},
		{name: "a bet sent twice", old: "proxy_next_upstream error timeout;\n        }\n        location = /ws", new: "proxy_next_upstream error timeout non_idempotent;\n        }\n        location = /ws", want: "non_idempotent"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !strings.Contains(conf, tt.old) {
				t.Fatalf("%s has no %q: the row no longer breaks what it says", nginxFile, tt.old)
			}
			err := checkProxyConfig(strings.Replace(conf, tt.old, tt.new, 1), limits)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("checkProxyConfig = %v, want it to say %q", err, tt.want)
			}
		})
	}
}

// proxyLimitsOf reads the limits the proxy answers to from .env.example.
func proxyLimitsOf(t *testing.T) proxyLimits {
	t.Helper()
	env := parseEnvExample(readFile(t, envExampleFile))
	webSockets, err := strconv.Atoi(env["REALTIME_MAX_CONNECTIONS"])
	if err != nil {
		t.Fatalf(".env.example names no REALTIME_MAX_CONNECTIONS: %v", err)
	}
	bffWrite, err := time.ParseDuration(env["BFF_WRITE_TIMEOUT"])
	if err != nil {
		t.Fatalf(".env.example names no BFF_WRITE_TIMEOUT: %v", err)
	}
	return proxyLimits{webSockets: webSockets, bffWrite: bffWrite}
}

// upstream is one upstream block: where its server is, and its other
// settings in their order.
type upstream struct {
	host, port string
	settings   []string
}

// upstreamsIn reads the upstream blocks of a file by their names.
func upstreamsIn(conf string) map[string]upstream {
	blocks := map[string]upstream{}
	for _, block := range regexp.MustCompile(`(?s)upstream (\w+) \{(.*?)\}`).FindAllStringSubmatch(conf, -1) {
		var u upstream
		for _, line := range strings.Split(block[2], "\n") {
			line = strings.TrimSpace(line)
			if server, found := strings.CutPrefix(line, "server "); found {
				u.host, u.port, _ = strings.Cut(strings.TrimSuffix(server, ";"), ":")
			} else if line != "" {
				u.settings = append(u.settings, line)
			}
		}
		blocks[block[1]] = u
	}
	return blocks
}

// The two stands run one nginx.conf and differ only in where the upstreams
// are: the compose stand's on the host, the kind stand's in the cluster.
// Every upstream nginx.conf proxies to is in both files, with the same port
// and settings.
func TestStand_webProxyUpstreams(t *testing.T) {
	conf := readFile(t, nginxFile)
	if len(upstreamsIn(conf)) > 0 || !strings.Contains(conf, "include /etc/nginx/upstreams.conf;") {
		t.Errorf("%s declares upstreams of its own or does not include /etc/nginx/upstreams.conf", nginxFile)
	}
	var proxied []string
	for _, pass := range regexp.MustCompile(`proxy_pass http://(\w+)`).FindAllStringSubmatch(conf, -1) {
		if !slices.Contains(proxied, pass[1]) {
			proxied = append(proxied, pass[1])
		}
	}
	slices.Sort(proxied)

	compose := upstreamsIn(readFile(t, composeUpstreamsFile))
	kind := upstreamsIn(readFile(t, kindUpstreamsFile))
	for file, blocks := range map[string]map[string]upstream{composeUpstreamsFile: compose, kindUpstreamsFile: kind} {
		if names := slices.Sorted(maps.Keys(blocks)); !slices.Equal(names, proxied) {
			t.Errorf("%s declares %v, nginx.conf proxies to %v", file, names, proxied)
		}
	}
	for name, c := range compose {
		k := kind[name]
		if c.host != "host.docker.internal" {
			t.Errorf("compose: %s is at %s, want host.docker.internal: the services run on the host", name, c.host)
		}
		if k.host == "" || k.host == "host.docker.internal" {
			t.Errorf("kind: %s is at %q, want the Service of the service", name, k.host)
		}
		if c.port != k.port || !slices.Equal(c.settings, k.settings) {
			t.Errorf("%s: compose has port %s and %v, kind port %s and %v; want them alike", name, c.port, c.settings, k.port, k.settings)
		}
	}
	idle, err := time.ParseDuration(parseEnvExample(readFile(t, envExampleFile))["BFF_IDLE_TIMEOUT"])
	if err != nil {
		t.Fatalf(".env.example names no BFF_IDLE_TIMEOUT: %v", err)
	}
	if err := checkKeptConnections(kind["bff"], idle); err != nil {
		t.Error(err)
	}
}

// checkKeptConnections holds the connections the proxy keeps to BFF under
// BFF's idle timeout: nginx drops one before BFF closes it, so no request
// goes out on a connection that is closing, and one kept to a pod that is
// gone is dropped soon.
func checkKeptConnections(bff upstream, idle time.Duration) error {
	for _, setting := range bff.settings {
		if value, found := strings.CutPrefix(setting, "keepalive_timeout "); found {
			kept, err := time.ParseDuration(strings.TrimSuffix(value, ";"))
			if err != nil || kept >= idle {
				return fmt.Errorf("the proxy keeps an idle connection to BFF for %s, want less than BFF_IDLE_TIMEOUT, %s", value, idle)
			}
			return nil
		}
	}
	return fmt.Errorf("the proxy keeps idle connections to BFF for nginx's 60 s, as long as BFF_IDLE_TIMEOUT, %s, or longer", idle)
}

// The proxy drops a connection kept to BFF before BFF's idle timeout. Each
// row breaks it in a copy of the real upstream.
func TestStand_webProxyKeptConnections(t *testing.T) {
	bff := upstreamsIn(readFile(t, kindUpstreamsFile))["bff"]
	tests := []struct {
		name     string
		settings []string
		wantErr  bool
	}{
		{name: "the stand's", settings: bff.settings},
		{name: "nginx's default", settings: slices.DeleteFunc(slices.Clone(bff.settings), func(s string) bool { return strings.HasPrefix(s, "keepalive_timeout") }), wantErr: true},
		{name: "as long as BFF's", settings: []string{"keepalive 16;", "keepalive_timeout 60s;"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := checkKeptConnections(upstream{settings: tt.settings}, time.Minute); (err != nil) != tt.wantErr {
				t.Errorf("checkKeptConnections = %v, want an error: %v", err, tt.wantErr)
			}
		})
	}
}

// A location to BFF waits for an answer a little past BFF's own deadline,
// more than it and at most 5 s more, bounds its connect, and never passes
// a request on once it was sent; a location to BFF the check cannot read
// is a problem, not a pass.
func TestStand_webProxyDeadlines(t *testing.T) {
	location := func(settings ...string) string {
		return "location /api/ {\nproxy_pass http://bff/;\n" + strings.Join(settings, "\n") + "\n}"
	}
	held := location("proxy_connect_timeout 2s;", "proxy_read_timeout 12s;", "proxy_next_upstream error timeout;")
	tests := []struct {
		name string
		code string
		want string
	}{
		{name: "just past the deadline", code: location("proxy_connect_timeout 2s;", "proxy_read_timeout 11s;")},
		{name: "5 s past the deadline", code: location("proxy_connect_timeout 2s;", "proxy_read_timeout 15s;")},
		{name: "6 s past the deadline", code: location("proxy_connect_timeout 2s;", "proxy_read_timeout 16s;"), want: "waits 16s for an answer"},
		{name: "at the deadline", code: location("proxy_connect_timeout 2s;", "proxy_read_timeout 10s;"), want: "waits 10s for an answer"},
		{name: "the back-office unbounded", code: held + "\n" + location("proxy_read_timeout 12s;"), want: "has no proxy_connect_timeout"},
		{name: "the back-office at nginx's connect", code: held + "\n" + location("proxy_connect_timeout 60s;", "proxy_read_timeout 12s;"), want: "bounds its connect at 60s, want 2s"},
		{name: "a connect without its unit", code: location("proxy_connect_timeout 2;", "proxy_read_timeout 12s;"), want: "bounds its connect at 2, want 2s"},
		{name: "the back-office sends twice", code: held + "\n" + location("proxy_connect_timeout 2s;", "proxy_read_timeout 12s;", "proxy_next_upstream error timeout non_idempotent;"), want: "non_idempotent"},
		{name: "a location it cannot read", code: held + "\nlocation /api/v2/ {\nproxy_set_header Host $host;\nproxy_pass http://bff/;\n}", want: "read as blocks, of 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var problems []string
			checkBFFLocations(tt.code, 10*time.Second, func(format string, args ...any) {
				problems = append(problems, fmt.Sprintf(format, args...))
			})
			got := strings.Join(problems, "; ")
			if tt.want == "" && got != "" || tt.want != "" && !strings.Contains(got, tt.want) {
				t.Errorf("problems %q, want %q", got, tt.want)
			}
		})
	}
}
