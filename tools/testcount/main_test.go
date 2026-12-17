package main

import (
	"strings"
	"testing"
)

func TestReport(t *testing.T) {
	tests := []struct {
		name       string
		events     string
		wantOutput string
		wantPassed int
		wantFailed bool
		wantErr    bool
	}{
		{
			name: "a package that passed leaves its ok line",
			events: `{"Action":"start","Package":"x"}
{"Action":"output","Package":"x","Output":"stand started\n"}
{"Action":"output","Package":"x","Test":"TestA","Output":"=== RUN   TestA\n"}
{"Action":"output","Package":"x","Test":"TestA/one","Output":"    a_test.go:9: noise\n"}
{"Action":"pass","Package":"x","Test":"TestA/one"}
{"Action":"pass","Package":"x","Test":"TestA"}
{"Action":"output","Package":"x","Output":"PASS\n"}
{"Action":"output","Package":"x","Output":"ok  \tx\t0.1s\n"}
{"Action":"pass","Package":"x"}
`,
			wantOutput: "ok  \tx\t0.1s\n",
			wantPassed: 2,
		},
		{
			name: "a failed test keeps its output and the package's",
			events: `{"Action":"output","Package":"x","Output":"stand started\n"}
{"Action":"output","Package":"x","Test":"TestA","Output":"    a_test.go:9: passing noise\n"}
{"Action":"pass","Package":"x","Test":"TestA"}
{"Action":"output","Package":"x","Test":"TestB/two","Output":"    b_test.go:5: two broke\n"}
{"Action":"fail","Package":"x","Test":"TestB/two"}
{"Action":"output","Package":"x","Test":"TestB","Output":"--- FAIL: TestB (0.00s)\n"}
{"Action":"fail","Package":"x","Test":"TestB"}
{"Action":"output","Package":"x","Output":"FAIL\tx\t0.1s\n"}
{"Action":"fail","Package":"x"}
`,
			wantOutput: "stand started\n    b_test.go:5: two broke\n--- FAIL: TestB (0.00s)\nFAIL\tx\t0.1s\n",
			wantPassed: 1,
			wantFailed: true,
		},
		{
			name: "a package without tests",
			events: `{"Action":"output","Package":"x","Output":"?   \tx\t[no test files]\n"}
{"Action":"skip","Package":"x"}
`,
			wantOutput: "?   \tx\t[no test files]\n",
		},
		{
			name: "a package that does not build",
			events: `{"ImportPath":"x [x.test]","Action":"build-output","Output":"x.go:3:1: syntax error\n"}
{"Action":"output","Package":"x","Output":"FAIL\tx [build failed]\n"}
{"Action":"fail","Package":"x"}
`,
			wantOutput: "x.go:3:1: syntax error\nFAIL\tx [build failed]\n",
			wantFailed: true,
		},
		{
			name: "a run cut short",
			events: `{"Action":"start","Package":"x"}
{"Action":"output","Package":"x","Output":"stand started\n"}
{"Action":"pass","Package":"x","Test":"TestA"}
{"Action":"output","Package":"x","Test":"TestB","Output":"=== RUN   TestB\n"}
`,
			wantOutput: "=== RUN   TestB\nstand started\ntestcount: x never finished\n",
			wantPassed: 1,
			wantFailed: true,
		},
		{
			name: "output that is not an event",
			events: `{"Action":"start","Package":"x"}
{"Action":"output","Package":"x","Output":"stand started\n"}
panic: the runner broke
`,
			wantOutput: "stand started\ntestcount: x never finished\n",
			wantFailed: true,
			wantErr:    true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var output strings.Builder
			passed, failed, err := report(strings.NewReader(tt.events), &output)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error %v, want one: %t", err, tt.wantErr)
			}
			if output.String() != tt.wantOutput {
				t.Errorf("output:\n%s\nwant:\n%s", output.String(), tt.wantOutput)
			}
			if passed != tt.wantPassed || failed != tt.wantFailed {
				t.Errorf("passed %d, failed %t; want %d, %t", passed, failed, tt.wantPassed, tt.wantFailed)
			}
		})
	}
}
