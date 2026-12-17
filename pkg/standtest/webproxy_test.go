package standtest

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// nginxFile is the stand's proxy, from this package's directory.
const nginxFile = "../../deploy/compose/web-proxy/nginx.conf"

// checkProxyConfig returns every web-proxy configuration rule broken, or
// nil: X-Forwarded-For is set to the connection's address wherever a header
// is set, never appended to; the log names no query string, cookie,
// Authorization or forwarded address; and the error log, whose lines quote
// the whole request line, is kept to critical ones.
func checkProxyConfig(conf string, webSockets int) error {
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
	if connections < 2*webSockets || files < 2*connections || !strings.Contains(code, "worker_processes 1;") {
		problem("one worker of %d connections and %d descriptors, want %d connections at least, twice the WebSockets of realtime-service, and twice as many descriptors", connections, files, 2*webSockets)
	}
	if !strings.Contains(code, "error_log /dev/stderr crit;") {
		problem("the error log is not kept to the critical lines: an error line quotes the request line with the ticket")
	}
	for _, needed := range []string{"location /api/ {\nproxy_pass http://bff/;", "location = /ws {\nproxy_pass http://realtime;", "proxy_set_header Upgrade $http_upgrade;"} {
		if !strings.Contains(code, needed) {
			problem("no %q: /api/ goes to BFF without its prefix, /ws to realtime-service with the upgrade", needed)
		}
	}
	return errors.Join(problems...)
}

// The stand's proxy replaces X-Forwarded-For and logs nothing a request
// carries but its method, host and path. Each row breaks one rule in a copy
// of the real file.
func TestStand_webProxy(t *testing.T) {
	conf := readFile(t, nginxFile)
	// The WebSockets one realtime-service holds, all through the proxy.
	webSockets, err := strconv.Atoi(parseEnvExample(readFile(t, envExampleFile))["REALTIME_MAX_CONNECTIONS"])
	if err != nil {
		t.Fatalf(".env.example names no REALTIME_MAX_CONNECTIONS: %v", err)
	}
	if err := checkProxyConfig(conf, webSockets); err != nil {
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
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !strings.Contains(conf, tt.old) {
				t.Fatalf("%s has no %q: the row no longer breaks what it says", nginxFile, tt.old)
			}
			err := checkProxyConfig(strings.Replace(conf, tt.old, tt.new, 1), webSockets)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("checkProxyConfig = %v, want it to say %q", err, tt.want)
			}
		})
	}
}
