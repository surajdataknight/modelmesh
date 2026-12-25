package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

const minimal = `{
  "providers": [{"name": "mock-a", "base_url": "http://127.0.0.1:9001/v1"}],
  "models": [{"name": "fast", "targets": [{"provider": "mock-a", "model": "mock-small"}]}]
}`

func TestParseAppliesDefaultsAndResolvesKeys(t *testing.T) {
	cfg, err := Parse([]byte(minimal), env(map[string]string{
		"MODELMESH_API_KEYS": "ci:sk-test-local-key, sk-anon-local-key",
	}))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Listen != ":8080" || cfg.Retry.MaxAttempts != 3 || cfg.Timeouts.Idle.D() != 30*time.Second {
		t.Fatalf("defaults not applied: %+v", cfg)
	}
	if cfg.Providers[0].MaxConcurrent != 256 {
		t.Fatalf("provider default max_concurrent = %d", cfg.Providers[0].MaxConcurrent)
	}
	if len(cfg.Auth.Keys) != 2 || cfg.Auth.Keys[0].Name != "ci" || cfg.Auth.Keys[1].Name != "key-2" {
		t.Fatalf("keys = %+v", cfg.Auth.Keys)
	}
}

func TestParseRejectsUnknownFields(t *testing.T) {
	_, err := Parse([]byte(`{"listne": ":1"}`), env(nil))
	if err == nil || !strings.Contains(err.Error(), "listne") {
		t.Fatalf("expected unknown-field error, got %v", err)
	}
}

func TestParseRejectsNumericDuration(t *testing.T) {
	_, err := Parse([]byte(`{"timeouts": {"idle": 30}}`), env(nil))
	if err == nil || !strings.Contains(err.Error(), "duration must be a string") {
		t.Fatalf("expected duration error, got %v", err)
	}
}

func TestValidateReportsAllProblems(t *testing.T) {
	raw := `{
	  "auth": {"mode": "api_keys"},
	  "retry": {"max_attempts": 0},
	  "providers": [
	    {"name": "a", "base_url": "ftp://x"},
	    {"name": "a", "base_url": "http://user:pw@host/v1", "api_key_env": "MISSING_KEY"}
	  ],
	  "models": [{"name": "m", "targets": [{"provider": "nope", "model": ""}]}]
	}`
	_, err := Parse([]byte(raw), env(nil))
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{
		"MISSING_KEY", "no keys were found", "max_attempts", "ftp://x",
		"duplicate provider", "must not embed credentials", "unknown provider", "must not be empty",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %q:\n%v", want, err)
		}
	}
}

func TestShutdownDelay(t *testing.T) {
	keys := env(map[string]string{"MODELMESH_API_KEYS": "sk-test-local-key"})
	cfg, err := Parse([]byte(minimal), keys)
	if err != nil || cfg.Timeouts.ShutdownDelay.D() != 5*time.Second {
		t.Fatalf("default shutdown_delay = %v, err %v; want 5s", cfg.Timeouts.ShutdownDelay.D(), err)
	}
	raw := strings.Replace(minimal, "{", `{"timeouts": {"shutdown_delay": "0s"},`, 1)
	if _, err := Parse([]byte(raw), keys); err != nil {
		t.Fatalf("shutdown_delay 0s must be valid: %v", err)
	}
	raw = strings.Replace(minimal, "{", `{"timeouts": {"shutdown_delay": "-1s"},`, 1)
	if _, err := Parse([]byte(raw), keys); err == nil || !strings.Contains(err.Error(), "timeouts.shutdown_delay: must not be negative") {
		t.Fatalf("negative shutdown_delay: err = %v", err)
	}
}

func TestDailyCooldown(t *testing.T) {
	keys := env(map[string]string{"MODELMESH_API_KEYS": "sk-test-local-key"})
	cfg, err := Parse([]byte(minimal), keys)
	if err != nil || cfg.Retry.DailyCooldown.D() != time.Hour {
		t.Fatalf("default daily_cooldown = %v, err %v; want 1h", cfg.Retry.DailyCooldown.D(), err)
	}
	for v, ok := range map[string]bool{"30s": true, "24h": true, "0s": false, "-1h": false, "25h": false} {
		raw := strings.Replace(minimal, "{", `{"retry": {"daily_cooldown": "`+v+`"},`, 1)
		cfg, err := Parse([]byte(raw), keys)
		if ok && (err != nil || cfg.Retry.DailyCooldown.D().String() == time.Hour.String()) {
			t.Errorf("daily_cooldown %s: err = %v; want it accepted and used", v, err)
		}
		if !ok && (err == nil || !strings.Contains(err.Error(), "retry.daily_cooldown: must be positive and at most 24h")) {
			t.Errorf("daily_cooldown %s: err = %v; want it refused", v, err)
		}
	}
}

func TestTargetTimeouts(t *testing.T) {
	keys := env(map[string]string{"MODELMESH_API_KEYS": "sk-test-local-key"})
	withTimeouts := func(o string) string {
		return strings.Replace(minimal, `"model": "mock-small"}`, `"model": "mock-small", "timeouts": `+o+`}`, 1)
	}
	cfg, err := Parse([]byte(withTimeouts(`{"first_token": "2m", "attempt": "5m"}`)), keys)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	first, idle, attempt := cfg.TimeoutsFor(cfg.Models[0].Targets[0])
	if first != 2*time.Minute || idle != 30*time.Second || attempt != 5*time.Minute {
		t.Fatalf("TimeoutsFor = %v, %v, %v; want 2m, 30s (global idle), 5m", first, idle, attempt)
	}
	first, idle, attempt = cfg.TimeoutsFor(Target{Provider: "mock-a", Model: "other"})
	if first != 30*time.Second || idle != 30*time.Second || attempt != 2*time.Minute {
		t.Fatalf("TimeoutsFor without own timeouts = %v, %v, %v; want the global 30s, 30s, 2m", first, idle, attempt)
	}

	for o, want := range map[string]string{
		`{"idle": "0s"}`:       "models[0].targets[0].timeouts.idle: must be positive",
		`{"attempt": "-1s"}`:   "models[0].targets[0].timeouts.attempt: must be positive",
		`{"request": "10m"}`:   `unknown field "request"`,
		`{"first_token": 120}`: "duration must be a string",
	} {
		if _, err := Parse([]byte(withTimeouts(o)), keys); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("timeouts %s: err = %v; want %q", o, err, want)
		}
	}
}

func TestTargetParams(t *testing.T) {
	keys := env(map[string]string{"MODELMESH_API_KEYS": "sk-test-local-key"})
	withParams := func(o string) string {
		return strings.Replace(minimal, `"model": "mock-small"}`, `"model": "mock-small", "params": `+o+`}`, 1)
	}
	for _, ok := range []string{`{"max_tokens": 8192, "extra_body": {"model": "nested is fine"}}`, `{}`} {
		if _, err := Parse([]byte(withParams(ok)), keys); err != nil {
			t.Errorf("params %s: %v; want them accepted", ok, err)
		}
	}
	for o, want := range map[string]string{
		`{"model": "x"}`:           `models[0].targets[0].params: "model" is set by the gateway`,
		`{"messages": []}`:         `models[0].targets[0].params: "messages" is set by the gateway`,
		`{"stream": true}`:         `models[0].targets[0].params: "stream" is set by the gateway`,
		`{"stream_options": null}`: `models[0].targets[0].params: "stream_options" is set by the gateway`,
		`{"Model": "x"}`:           `models[0].targets[0].params: "Model" is set by the gateway`,
		`["max_tokens"]`:           "cannot unmarshal array",
	} {
		if _, err := Parse([]byte(withParams(o)), keys); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("params %s: err = %v; want %q", o, err, want)
		}
	}
}

func TestAuthNoneMustBeExplicit(t *testing.T) {
	raw := strings.Replace(minimal, "{", `{"auth": {"mode": "none"},`, 1)
	if _, err := Parse([]byte(raw), env(nil)); err != nil {
		t.Fatalf("explicit none should be valid: %v", err)
	}
	if _, err := Parse([]byte(minimal), env(nil)); err == nil {
		t.Fatal("missing keys without explicit mode none must fail")
	}
}

func TestParseKeys(t *testing.T) {
	cases := []struct {
		in      string
		wantErr string
		want    int
	}{
		{in: "", want: 0},
		{in: "# comment, a:0123456789abcdef0", want: 1},
		{in: "a:short", wantErr: "shorter than 16"},
		{in: "a:0123456789abcdef0,a:0123456789abcdef1", wantErr: "duplicate"},
		{in: "a:", wantErr: "empty key"},
	}
	for _, c := range cases {
		keys, err := ParseKeys(c.in)
		if c.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("ParseKeys(%q) err = %v, want %q", c.in, err, c.wantErr)
			}
			continue
		}
		if err != nil || len(keys) != c.want {
			t.Errorf("ParseKeys(%q) = %v, %v; want %d keys", c.in, keys, err, c.want)
		}
	}
}

func TestKeysFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "keys")
	if err := os.WriteFile(path, []byte("# team keys\nweb:sk-web-local-key\n\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	encodedPath, err := json.Marshal(path)
	if err != nil {
		t.Fatal(err)
	}
	raw := strings.Replace(minimal, "{", `{"auth": {"keys_file": `+string(encodedPath)+`},`, 1)
	cfg, err := Parse([]byte(raw), env(nil))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if len(cfg.Auth.Keys) != 1 || cfg.Auth.Keys[0].Name != "web" {
		t.Fatalf("keys = %+v", cfg.Auth.Keys)
	}
}

func TestExampleConfigsAreValid(t *testing.T) {
	matches, err := filepath.Glob("../../configs/*.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) == 0 {
		t.Skip("no example configs found")
	}
	e := env(map[string]string{
		"MODELMESH_API_KEYS": "dev:sk-dev-local-key",
		"GROQ_API_KEY":       "sk-not-used",
	})
	for _, m := range matches {
		raw, err := os.ReadFile(m)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Parse(raw, e); err != nil {
			t.Errorf("%s: %v", m, err)
		}
	}
}

func TestIsLoopback(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:9090": true, "localhost:1": true, "[::1]:9": true,
		":9090": false, "0.0.0.0:9090": false, "10.0.0.1:9": false,
	} {
		if got := IsLoopback(addr); got != want {
			t.Errorf("IsLoopback(%q) = %v, want %v", addr, got, want)
		}
	}
}

func TestKeysFileCommentsNeverBecomeKeys(t *testing.T) {
	const live = "web:live-key-00000001"
	const dead = "# revoked: old:dead-key-00000001, ci:dead-key-00000002"
	web := APIKey{Name: "web", Value: "live-key-00000001"}
	for _, c := range []struct {
		name, src string
		want      []APIKey
	}{
		{"comment line", dead + "\n" + live + "\n", []APIKey{web}},
		{"Windows line ends", dead + "\r\n" + live + "\r\n", []APIKey{web}},
		{"indented comment", "\t " + dead + "\n" + live + "\n", []APIKey{web}},
		{"comment after a key", live + " " + dead + "\n", []APIKey{web}},
		{"comment after a comma", live + "," + dead + "\n", []APIKey{web}},
		{"byte order mark, comment", "\ufeff" + dead + "\n" + live + "\n", []APIKey{web}},
		{"byte order mark, key", "\ufeff" + live + "\n", []APIKey{web}},
		{"non-breaking space", "\u00a0" + dead + "\n" + live + "\u00a0" + dead + "\n", []APIKey{web}},
		{"# inside a key", "web:live#key-00000001\n", []APIKey{{Name: "web", Value: "live#key-00000001"}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "keys")
			if err := os.WriteFile(path, []byte(c.src), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg := Defaults()
			cfg.Auth.KeysFile = path
			if err := cfg.resolveSecrets(env(nil)); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(cfg.Auth.Keys, c.want) {
				t.Fatalf("keys = %+v, want %+v", cfg.Auth.Keys, c.want)
			}
		})
	}
}
