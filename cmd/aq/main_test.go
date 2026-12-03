package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// run_cli invokes run with captured output.
func run_cli(t *testing.T, args []string, stdin string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = run(args, strings.NewReader(stdin), &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestRootHelpListsSubcommands(t *testing.T) {
	code, stdout, stderr := run_cli(t, []string{"--help"}, "")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	output := stdout + stderr
	for _, want := range []string{"Usage:", "publish", "subscribe", "ack", "describe", "list", "create", "trim", "clear", "reset", "ping", "--addr"} {
		if !strings.Contains(output, want) {
			t.Errorf("help output does not mention %q:\n%s", want, output)
		}
	}
}

func TestSubcommandHelp(t *testing.T) {
	commands := []string{"publish", "subscribe", "ack", "describe", "list", "create", "trim", "clear", "reset", "ping"}
	for _, command := range commands {
		t.Run(command, func(t *testing.T) {
			code, stdout, stderr := run_cli(t, []string{command, "--help"}, "")
			if code != 0 {
				t.Fatalf("exit code = %d, want 0", code)
			}
			output := stdout + stderr
			if !strings.Contains(output, "Usage:") {
				t.Errorf("no usage text for %s:\n%s", command, output)
			}
			if !strings.Contains(output, "aq "+command) {
				t.Errorf("usage text for %s does not name the command:\n%s", command, output)
			}
		})
	}
}

func TestGlobalAddrFlagBeforeSubcommand(t *testing.T) {
	code, _, _ := run_cli(t, []string{"--addr", "http://127.0.0.1:1", "trim", "--help"}, "")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
}

func TestUsageErrors(t *testing.T) {
	cases := []struct {
		name  string
		args  []string
		stdin string
		want  string
	}{
		{"no command", nil, "", "Usage:"},
		{"unknown command", []string{"bogus"}, "", "unknown command"},
		{"publish missing channel", []string{"publish"}, "", "--channel is required"},
		{"publish bad metadata", []string{"publish", "--channel", "c", "--metadata", "oops"}, "", "KEY=VALUE"},
		{"subscribe missing channel", []string{"subscribe"}, "", "--channel is required"},
		{"subscribe negative drop", []string{"subscribe", "--channel", "c", "--drop-after", "-1"}, "", "must not be negative"},
		{"ack missing consumer", []string{"ack", "--channel", "c", "--offset", "1"}, "", "--consumer-id is required"},
		{"ack missing offset", []string{"ack", "--channel", "c", "--consumer-id", "x"}, "", "--offset is required"},
		{"describe missing channel", []string{"describe"}, "", "--channel is required"},
		{"create bad ttl", []string{"create", "--channel", "c", "--ttl", "-1s"}, "", "must not be negative"},
		{"create tiny ttl", []string{"create", "--channel", "c", "--ttl", "1ms"}, "", "at least 1s"},
		{"trim missing before", []string{"trim", "--channel", "c"}, "", "--before is required"},
		{"clear missing channel", []string{"clear"}, "", "--channel is required"},
		{"reset missing channel", []string{"reset"}, "", "--channel is required"},
		{"reset tiny ttl", []string{"reset", "--channel", "c", "--ttl", "1ms"}, "", "at least 1s"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := run_cli(t, tc.args, tc.stdin)
			if code != 2 {
				t.Fatalf("exit code = %d, want 2", code)
			}
			output := stdout + stderr
			if !strings.Contains(output, tc.want) {
				t.Errorf("output does not contain %q:\n%s", tc.want, output)
			}
		})
	}
}

// Multi-line stdin with a single --idempotency-key must be rejected before any
// network traffic is attempted.
func TestPublishRejectsMultiLineWithIdempotencyKey(t *testing.T) {
	code, _, stderr := run_cli(t, []string{
		"publish", "--channel", "c", "--idempotency-key", "k",
	}, "one\ntwo\n")
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr, "single token") {
		t.Fatalf("stderr does not explain the idempotency-key restriction:\n%s", stderr)
	}
}

// Empty stdin without --text publishes nothing and needs no server.
func TestPublishEmptyStdinIsNoOp(t *testing.T) {
	code, _, stderr := run_cli(t, []string{"publish", "--channel", "c"}, "")
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	if !strings.Contains(stderr, "no tokens") {
		t.Fatalf("stderr does not mention the empty input:\n%s", stderr)
	}
}

func TestParseMetadataFlag(t *testing.T) {
	var metadata metadataFlag
	if err := metadata.Set("a=1"); err != nil {
		t.Fatalf("Set(a=1): %v", err)
	}
	if err := metadata.Set("b=2=3"); err != nil {
		t.Fatalf("Set(b=2=3): %v", err)
	}
	if got, want := metadata.String(), "a=1,b=2=3"; got != want {
		t.Fatalf("metadata String() = %q, want %q", got, want)
	}
	if got := metadata.to_map()["b"]; got != "2=3" {
		t.Fatalf("metadata[b] = %q, want %q", got, "2=3")
	}
	if err := metadata.Set("missing-equals"); err == nil {
		t.Fatal("Set(missing-equals) = nil, want an error")
	}
}

func TestPing(t *testing.T) {
	t.Run("healthy", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"status":"ok","service":"agent-queue"}`)
		}))
		defer server.Close()

		code, stdout, stderr := run_cli(t, []string{"ping", "--addr", server.URL}, "")
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (stderr: %s)", code, stderr)
		}
		if !strings.Contains(stdout, "ok:") {
			t.Fatalf("stdout = %q, want a success line", stdout)
		}
	})

	t.Run("unhealthy status", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `{"status":"degraded"}`)
		}))
		defer server.Close()

		code, _, stderr := run_cli(t, []string{"ping", "--addr", server.URL}, "")
		if code != 1 {
			t.Fatalf("exit code = %d, want 1", code)
		}
		if !strings.Contains(stderr, "reported status") {
			t.Fatalf("stderr = %q, want a status error", stderr)
		}
	})

	t.Run("unreachable", func(t *testing.T) {
		code, _, stderr := run_cli(t, []string{"ping", "--addr", "http://127.0.0.1:1"}, "")
		if code != 1 {
			t.Fatalf("exit code = %d, want 1", code)
		}
		if !strings.Contains(stderr, "not reachable") {
			t.Fatalf("stderr = %q, want an unreachable error", stderr)
		}
	})
}
