package config

import (
	"strings"
	"testing"
)

func parseNoAuth(t *testing.T, providers, models string) (*Config, error) {
	t.Helper()
	raw := `{"auth": {"mode": "none"}, "providers": [` + providers + `], "models": [` + models + `]}`
	return Parse([]byte(raw), env(nil))
}

const twoProviders = `{"name": "local", "base_url": "http://127.0.0.1:11434/v1"},
	{"name": "cloud", "base_url": "https://api.example.com/v1", "price_per_1k_prompt": 0.5, "price_per_1k_completion": 1.5}`

func TestGoalsAndGoalNamesAreValidated(t *testing.T) {
	cases := []struct {
		name, models, want string
	}{
		{"unknown goal", `{"name": "m", "goal": "quickest", "targets": [{"provider": "local", "model": "x"}]}`,
			`models[0].goal: must be fastest, cheapest, or best (got "quickest")`},
		{"unknown request goal", `{"name": "m", "request_goals": ["fast"], "targets": [{"provider": "local", "model": "x"}]}`,
			`models[0].request_goals[0]: must be fastest, cheapest, or best (got "fast")`},
		{"duplicate request goal", `{"name": "m", "request_goals": ["best", "best"], "targets": [{"provider": "local", "model": "x", "quality": 1}]}`,
			`models[0].request_goals[1]: duplicate goal "best"`},
		{"goal name clashes with an alias", `{"name": "m", "request_goals": ["fastest"], "targets": [{"provider": "local", "model": "x"}]},
			{"name": "m:fastest", "targets": [{"provider": "local", "model": "y"}]}`,
			`models[0].request_goals[0]: model name "m:fastest" is already in use`},
		{"quality on some targets only", `{"name": "m", "targets": [{"provider": "local", "model": "x", "quality": 2},
			{"provider": "cloud", "model": "y"}]}`,
			`models[0]: quality is set on 1 of 2 targets; set it on every target or on none`},
		{"negative target price", `{"name": "m", "targets": [{"provider": "cloud", "model": "y", "price_per_1k_prompt": -1}]}`,
			`models[0].targets[0]: prices must not be negative`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := parseNoAuth(t, twoProviders, c.models)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("want error %q, got %v", c.want, err)
			}
		})
	}

	cfg, err := parseNoAuth(t, twoProviders, `{"name": "m", "goal": "best", "request_goals": ["fastest", "cheapest"],
		"targets": [{"provider": "local", "model": "x", "quality": 1}, {"provider": "cloud", "model": "y", "quality": 3}]}`)
	if err != nil {
		t.Fatalf("valid goals rejected: %v", err)
	}
	if got := GoalName(cfg.Models[0].Name, cfg.Models[0].RequestGoals[0]); got != "m:fastest" {
		t.Fatalf("GoalName = %q", got)
	}
}

func TestTargetPrice(t *testing.T) {
	providers := `{"name": "local", "base_url": "http://127.0.0.1:11434/v1"},
	{"name": "cloud", "base_url": "https://api.example.com/v1", "price_per_1k_prompt": 0.5, "price_per_1k_completion": 1.5},
	{"name": "free", "base_url": "https://api.example.com/v1", "price_per_1k_prompt": 0},
	{"name": "nameless", "base_url": "https://api.example.org/v1"}`
	cfg, err := parseNoAuth(t, providers, `{"name": "m", "targets": [
		{"provider": "local", "model": "a"},
		{"provider": "cloud", "model": "b"},
		{"provider": "cloud", "model": "c", "price_per_1k_prompt": 0.1, "price_per_1k_completion": 0.2},
		{"provider": "free", "model": "d"},
		{"provider": "nameless", "model": "e"},
		{"provider": "nameless", "model": "f", "price_per_1k_completion": 4}]}`)
	if err != nil {
		t.Fatal(err)
	}
	want := []Price{
		{0, 0, true},     // no price, local address: free
		{0.5, 1.5, true}, // the provider's price
		{0.1, 0.2, true}, // the target's own price wins
		{0, 0, true},     // a written 0 is a price
		{0, 0, false},    // no price, not local: unknown
		{0, 4, true},     // half a pair: the other half counts as 0
	}
	for i, tg := range cfg.Models[0].Targets {
		if got := cfg.TargetPrice(tg); got != want[i] {
			t.Errorf("target %s: price %+v, want %+v", tg.Model, got, want[i])
		}
	}
}

func TestIsLocalURL(t *testing.T) {
	for url, want := range map[string]bool{
		"http://127.0.0.1:11434/v1":            true,
		"http://localhost:8000/v1":             true,
		"http://[::1]:8000/v1":                 true,
		"http://10.0.0.5/v1":                   true,
		"http://192.168.1.20:8080/v1":          true,
		"http://172.20.0.3/v1":                 true,
		"http://[fd00::5]/v1":                  true,
		"http://host.docker.internal:11434/v1": true,
		"http://ollama:11434/v1":               true,
		"https://api.openai.com/v1":            false,
		"https://8.8.8.8/v1":                   false,
		"http://vllm.internal.example.com/v1":  false,
	} {
		if got := IsLocalURL(url); got != want {
			t.Errorf("IsLocalURL(%q) = %v, want %v", url, got, want)
		}
	}
}

func TestWarnings(t *testing.T) {
	providers := twoProviders + `, {"name": "other", "base_url": "https://api.example.org/v1"}`
	cfg, err := parseNoAuth(t, providers, `
		{"name": "plain", "targets": [{"provider": "other", "model": "x"}, {"provider": "cloud", "model": "a"}, {"provider": "cloud", "model": "b"}]},
		{"name": "mixed", "goal": "cheapest", "targets": [{"provider": "other", "model": "x"}, {"provider": "local", "model": "y"}]},
		{"name": "shared", "request_goals": ["cheapest"], "targets": [{"provider": "cloud", "model": "a"}, {"provider": "cloud", "model": "b"}]},
		{"name": "unpriced", "goal": "cheapest", "targets": [{"provider": "other", "model": "x"}]},
		{"name": "noquality", "goal": "best", "targets": [{"provider": "other", "model": "x"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(cfg.Warnings(), "\n")
	for _, want := range []string{
		`model "mixed": no price for other/x; under "cheapest" it is tried after every priced target`,
		`model "shared": a, b of provider "cloud" share the provider's price; set each target's own price`,
		`model "unpriced": no target has a known price, so "cheapest" ranks by speed alone`,
		`model "noquality": no target has a quality, so "best" ranks by speed alone`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing warning %q in:\n%s", want, got)
		}
	}
	if strings.Contains(got, `"plain"`) {
		t.Errorf("a model without the cheapest goal got a price warning:\n%s", got)
	}
}

func TestHedgeAfter(t *testing.T) {
	two := `"targets": [{"provider": "local", "model": "x"}, {"provider": "cloud", "model": "y"}]}`
	if _, err := parseNoAuth(t, twoProviders, `{"name": "m", "hedge_after": "-1s", `+two); err == nil ||
		!strings.Contains(err.Error(), "models[0].hedge_after: must not be negative") {
		t.Fatalf("negative hedge_after: err = %v", err)
	}
	cfg, err := parseNoAuth(t, twoProviders, `{"name": "fine", "hedge_after": "3s", `+two+`,
		{"name": "alone", "hedge_after": "3s", "targets": [{"provider": "local", "model": "x"}]},
		{"name": "twice", "hedge_after": "3s", "targets": [{"provider": "local", "model": "x"}, {"provider": "local", "model": "x"}]},
		{"name": "off", "hedge_after": "0s", "targets": [{"provider": "local", "model": "x"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	want := `model "alone": hedge_after has no effect: there is no second target to ask
model "twice": hedge_after has no effect: there is no second target to ask`
	if got := strings.Join(cfg.Warnings(), "\n"); got != want {
		t.Fatalf("warnings:\n%s\nwant:\n%s", got, want)
	}
	cfg.Retry.MaxAttempts = 1
	if got := cfg.Warnings(); len(got) != 3 || !strings.Contains(got[0], "retry.max_attempts allows one attempt only") {
		t.Fatalf("with one attempt: warnings = %q", got)
	}
}
