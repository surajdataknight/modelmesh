// Package config loads, defaults, and validates the ModelMesh gateway
// configuration. Configuration is JSON (standard library only); secrets are
// never stored in the file — only the names of environment variables that
// hold them.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode"
)

// Duration is a time.Duration that marshals to and from JSON strings such as
// "250ms" or "30s". Bare numbers are rejected to avoid unit ambiguity.
type Duration time.Duration

// D returns the value as a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

// MarshalJSON implements json.Marshaler.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON implements json.Unmarshaler.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"500ms\" or \"30s\", got %s", string(b))
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	*d = Duration(v)
	return nil
}

// Config is the root gateway configuration.
type Config struct {
	Listen      string     `json:"listen"`
	AdminListen string     `json:"admin_listen"`
	LogLevel    string     `json:"log_level"`
	TLS         TLS        `json:"tls"`
	Auth        Auth       `json:"auth"`
	Limits      Limits     `json:"limits"`
	Timeouts    Timeouts   `json:"timeouts"`
	Retry       Retry      `json:"retry"`
	Breaker     Breaker    `json:"breaker"`
	Providers   []Provider `json:"providers"`
	Models      []Model    `json:"models"`
	// HideUpstream keeps clients from being told which provider and upstream
	// model answered: no X-ModelMesh-Provider, X-ModelMesh-Upstream-Model and
	// X-ModelMesh-Moves headers, the answer's "model" set to the alias, and a provider's 4xx
	// body or error event replaced by the gateway's own error. Logs and
	// metrics still name them.
	HideUpstream bool `json:"hide_upstream"`
}

// TLS optionally enables HTTPS on the public listener.
type TLS struct {
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
}

// Enabled reports whether TLS is configured.
func (t TLS) Enabled() bool { return t.CertFile != "" || t.KeyFile != "" }

// Auth configures client authentication.
type Auth struct {
	// Mode is "api_keys" (default) or "none". "none" must be chosen
	// explicitly; the gateway never silently runs unauthenticated.
	Mode string `json:"mode"`
	// KeysEnv names an environment variable holding a comma-separated list
	// of keys, each optionally prefixed by a name: "ci:sk-abc,web:sk-def".
	KeysEnv string `json:"keys_env"`
	// KeysFile is an alternative to KeysEnv: one key (or name:key) per line.
	KeysFile string `json:"keys_file"`

	// Keys holds the resolved keys. It is never read from or written to JSON.
	Keys []APIKey `json:"-"`
}

// APIKey is a resolved client key.
type APIKey struct {
	Name  string
	Value string
}

// Limits bounds resource usage.
type Limits struct {
	MaxBodyBytes          int64    `json:"max_body_bytes"`
	MaxResponseBytes      int64    `json:"max_response_bytes"`
	MaxEventBytes         int      `json:"max_event_bytes"`
	MaxConcurrentRequests int      `json:"max_concurrent_requests"`
	AdmissionWait         Duration `json:"admission_wait"`
	PerKeyRPS             float64  `json:"per_key_rps"`
	PerKeyBurst           int      `json:"per_key_burst"`
}

// Timeouts groups every deadline the gateway enforces.
type Timeouts struct {
	// Request is the overall deadline for one client request, all attempts
	// and the full stream included.
	Request Duration `json:"request"`
	// FirstToken bounds the time from sending an upstream streaming request
	// to receiving its first SSE event (headers included).
	FirstToken Duration `json:"first_token"`
	// Idle bounds the wait for the next upstream SSE event.
	Idle Duration `json:"idle"`
	// Attempt bounds one non-streaming upstream attempt.
	Attempt Duration `json:"attempt"`
	// ClientWrite bounds a single write to the client (slow consumers).
	ClientWrite Duration `json:"client_write"`
	// BodyRead bounds reading the client request body.
	BodyRead Duration `json:"body_read"`
	// ReadHeader bounds reading client request headers.
	ReadHeader Duration `json:"read_header"`
	// IdleConn is the server keep-alive idle timeout.
	IdleConn Duration `json:"idle_conn"`
	// ShutdownGrace is how long in-flight requests may drain on shutdown.
	ShutdownGrace Duration `json:"shutdown_grace"`
	// ShutdownDelay is how long, on shutdown, /readyz answers 503 while
	// requests are still accepted, before the listener closes and
	// ShutdownGrace starts. It gives a load balancer time to see the 503
	// and stop sending traffic. 0 closes the listener at once.
	ShutdownDelay Duration `json:"shutdown_delay"`
}

// Retry configures retries and failover.
type Retry struct {
	MaxAttempts int      `json:"max_attempts"`
	BaseBackoff Duration `json:"base_backoff"`
	MaxBackoff  Duration `json:"max_backoff"`
	// BudgetRatio is the fraction of requests that may be retried over time.
	BudgetRatio float64 `json:"budget_ratio"`
	// BudgetMinPerSecond guarantees a floor of retries per second so that
	// low-traffic gateways can still retry.
	BudgetMinPerSecond float64 `json:"budget_min_per_second"`
	// DefaultCooldown applies after a 429 that does not say how long to wait.
	DefaultCooldown Duration `json:"default_cooldown"`
	// MaxCooldown caps the wait a provider asks for, unless a daily quota
	// is used up.
	MaxCooldown Duration `json:"max_cooldown"`
	// DailyCooldown applies after a 429 that says a daily quota is used up
	// but not for how long.
	DailyCooldown Duration `json:"daily_cooldown"`
}

// Breaker configures the circuit breaker kept for each model on each provider.
type Breaker struct {
	FailureThreshold int      `json:"failure_threshold"`
	OpenDuration     Duration `json:"open_duration"`
	HalfOpenProbes   int      `json:"half_open_probes"`
}

// Provider is an upstream OpenAI-compatible endpoint.
type Provider struct {
	Name string `json:"name"`
	// BaseURL includes the API prefix, e.g. "http://127.0.0.1:11434/v1".
	BaseURL string `json:"base_url"`
	// APIKeyEnv names the environment variable holding the provider key.
	// Empty means no Authorization header is sent (mock, Ollama).
	APIKeyEnv     string `json:"api_key_env"`
	MaxConcurrent int    `json:"max_concurrent"`
	// Prices are in USD per 1,000 tokens. They feed the estimated cost
	// metric and the "cheapest" goal, for every target of this provider
	// that sets no price of its own. See Config.TargetPrice for a missing
	// price.
	PricePer1KPrompt     *float64 `json:"price_per_1k_prompt,omitempty"`
	PricePer1KCompletion *float64 `json:"price_per_1k_completion,omitempty"`

	// APIKey is resolved from APIKeyEnv at load time.
	APIKey string `json:"-"`
}

// Model maps a public model alias to a list of upstream targets. Without a
// goal the targets are tried in the order listed; with one they are ranked
// for each request.
type Model struct {
	Name string `json:"name"`
	// Goal is GoalFastest, GoalCheapest, GoalBest, or empty (list order).
	Goal string `json:"goal,omitempty"`
	// RequestGoals are goals a client may ask for by name: each one adds
	// the model name GoalName(Name, goal).
	RequestGoals []string `json:"request_goals,omitempty"`
	// HedgeAfter is how long a target may take to begin its answer before
	// one more target is asked beside it; the first to answer is used. 0
	// (the default) never asks two.
	HedgeAfter Duration `json:"hedge_after,omitempty"`
	Targets    []Target `json:"targets"`
}

// Target is one upstream (provider, model) pair.
type Target struct {
	Provider string `json:"provider"`
	Model    string `json:"model"`
	// Prices in USD per 1,000 tokens for this target only; when both are
	// absent the provider's prices apply.
	PricePer1KPrompt     *float64 `json:"price_per_1k_prompt,omitempty"`
	PricePer1KCompletion *float64 `json:"price_per_1k_completion,omitempty"`
	// Quality ranks targets for GoalBest: higher is better. Set it on every
	// target of a model or on none.
	Quality *int `json:"quality,omitempty"`
	// Timeouts are this target's own per-attempt timeouts, for a model
	// slower than the others (such as a reasoning model that thinks before
	// its first token).
	Timeouts *TargetTimeouts `json:"timeouts,omitempty"`
	// Params are request fields sent to this target only, such as
	// max_tokens. A field the client sends itself wins over the one here.
	Params map[string]json.RawMessage `json:"params,omitempty"`
}

// TargetTimeouts replace timeouts.first_token, idle, and attempt for one
// target; a field left out keeps the global value.
type TargetTimeouts struct {
	FirstToken *Duration `json:"first_token,omitempty"`
	Idle       *Duration `json:"idle,omitempty"`
	Attempt    *Duration `json:"attempt,omitempty"`
}

// TimeoutsFor returns the first-token, idle, and attempt timeouts of t: its
// own where set, else the global ones.
func (c *Config) TimeoutsFor(t Target) (firstToken, idle, attempt time.Duration) {
	firstToken, idle, attempt = c.Timeouts.FirstToken.D(), c.Timeouts.Idle.D(), c.Timeouts.Attempt.D()
	if o := t.Timeouts; o != nil {
		if o.FirstToken != nil {
			firstToken = o.FirstToken.D()
		}
		if o.Idle != nil {
			idle = o.Idle.D()
		}
		if o.Attempt != nil {
			attempt = o.Attempt.D()
		}
	}
	return firstToken, idle, attempt
}

// Routing goals.
const (
	GoalFastest  = "fastest"  // lowest expected wait
	GoalCheapest = "cheapest" // lowest price for the request
	GoalBest     = "best"     // highest quality
)

func validGoal(g string) bool { return g == GoalFastest || g == GoalCheapest || g == GoalBest }

// GoalName is the model name a client sends to ask for goal on alias.
func GoalName(alias, goal string) string { return alias + ":" + goal }

// Price is a target's price in USD per 1,000 tokens.
type Price struct {
	Prompt, Completion float64
	// Known is false when no price is written for the target or its
	// provider and the provider is not on a local address.
	Known bool
}

// TargetPrice resolves the price of t: its own prices if either is set,
// else its provider's if either is set, else free when the provider is on
// a local address (IsLocalURL), else unknown. A written 0 is a price; the
// missing half of a pair counts as 0.
func (c *Config) TargetPrice(t Target) Price {
	if t.PricePer1KPrompt != nil || t.PricePer1KCompletion != nil {
		return Price{Prompt: deref(t.PricePer1KPrompt), Completion: deref(t.PricePer1KCompletion), Known: true}
	}
	for _, p := range c.Providers {
		if p.Name != t.Provider {
			continue
		}
		if p.PricePer1KPrompt != nil || p.PricePer1KCompletion != nil {
			return Price{Prompt: deref(p.PricePer1KPrompt), Completion: deref(p.PricePer1KCompletion), Known: true}
		}
		return Price{Known: IsLocalURL(p.BaseURL)}
	}
	return Price{}
}

func deref(f *float64) float64 {
	if f == nil {
		return 0
	}
	return *f
}

// IsLocalURL reports whether baseURL points at this machine or a private
// network: a loopback or private address, host.docker.internal, or a host
// name without a dot (localhost, a Compose service, a LAN name).
func IsLocalURL(baseURL string) bool {
	u, err := url.Parse(baseURL)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback() || ip.IsPrivate()
	}
	return host == "host.docker.internal" || (host != "" && !strings.Contains(host, "."))
}

// Defaults returns a configuration with every default applied and no
// providers or models.
func Defaults() Config {
	return Config{
		Listen:      ":8080",
		AdminListen: "127.0.0.1:9090",
		LogLevel:    "info",
		Auth:        Auth{Mode: "api_keys", KeysEnv: "MODELMESH_API_KEYS"},
		Limits: Limits{
			MaxBodyBytes:          1 << 20,
			MaxResponseBytes:      8 << 20,
			MaxEventBytes:         1 << 20,
			MaxConcurrentRequests: 2048,
			PerKeyBurst:           0,
		},
		Timeouts: Timeouts{
			Request:       Duration(5 * time.Minute),
			FirstToken:    Duration(30 * time.Second),
			Idle:          Duration(30 * time.Second),
			Attempt:       Duration(2 * time.Minute),
			ClientWrite:   Duration(10 * time.Second),
			BodyRead:      Duration(10 * time.Second),
			ReadHeader:    Duration(10 * time.Second),
			IdleConn:      Duration(2 * time.Minute),
			ShutdownGrace: Duration(30 * time.Second),
			ShutdownDelay: Duration(5 * time.Second),
		},
		Retry: Retry{
			MaxAttempts:        3,
			BaseBackoff:        Duration(100 * time.Millisecond),
			MaxBackoff:         Duration(2 * time.Second),
			BudgetRatio:        0.2,
			BudgetMinPerSecond: 5,
			DefaultCooldown:    Duration(time.Second),
			MaxCooldown:        Duration(time.Minute),
			DailyCooldown:      Duration(time.Hour),
		},
		Breaker: Breaker{
			FailureThreshold: 5,
			OpenDuration:     Duration(10 * time.Second),
			HalfOpenProbes:   1,
		},
	}
}

// Load reads, defaults, resolves secrets, and validates the file at path.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return Parse(raw, os.Getenv)
}

// Parse decodes raw JSON on top of Defaults, resolves secrets through
// getenv, and validates the result. Unknown fields are rejected so typos
// fail at startup instead of being silently ignored.
func Parse(raw []byte, getenv func(string) string) (*Config, error) {
	cfg := Defaults()
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if dec.More() {
		return nil, errors.New("parse config: trailing data after JSON object")
	}
	applyProviderDefaults(&cfg)
	// Report secret and semantic problems together so one startup shows
	// every mistake instead of one per restart.
	if err := errors.Join(cfg.resolveSecrets(getenv), cfg.Validate()); err != nil {
		return nil, fmt.Errorf("invalid config:\n%w", err)
	}
	return &cfg, nil
}

func applyProviderDefaults(cfg *Config) {
	for i := range cfg.Providers {
		if cfg.Providers[i].MaxConcurrent == 0 {
			cfg.Providers[i].MaxConcurrent = 256
		}
	}
	if cfg.Limits.PerKeyRPS > 0 && cfg.Limits.PerKeyBurst == 0 {
		cfg.Limits.PerKeyBurst = int(cfg.Limits.PerKeyRPS)
		if cfg.Limits.PerKeyBurst < 1 {
			cfg.Limits.PerKeyBurst = 1
		}
	}
}

func (c *Config) resolveSecrets(getenv func(string) string) error {
	var errs []error
	if c.Auth.Mode == "api_keys" {
		var src string
		switch {
		case c.Auth.KeysFile != "":
			b, err := os.ReadFile(c.Auth.KeysFile)
			if err != nil {
				errs = append(errs, fmt.Errorf("auth.keys_file: %w", err))
			}
			// Some Windows editors start a file with a byte order mark.
			lines := strings.Split(strings.TrimPrefix(string(b), "\ufeff"), "\n")
			for i := range lines {
				lines[i] = stripComment(lines[i])
			}
			src = strings.Join(lines, ",")
		case c.Auth.KeysEnv != "":
			src = getenv(c.Auth.KeysEnv)
		}
		keys, err := ParseKeys(src)
		if err != nil {
			errs = append(errs, err)
		}
		c.Auth.Keys = keys
	}
	for i := range c.Providers {
		p := &c.Providers[i]
		if p.APIKeyEnv == "" {
			continue
		}
		key := getenv(p.APIKeyEnv)
		p.APIKey = key
		if p.APIKey == "" {
			errs = append(errs, fmt.Errorf("provider %q: environment variable %s is empty or unset", p.Name, p.APIKeyEnv))
		}
	}
	return errors.Join(errs...)
}

// stripComment cuts a keys_file line at a '#' that starts a comment: at the
// start of the line or after white space or a comma. It runs before the line is
// split at commas, so no part of a comment can become a key.
func stripComment(line string) string {
	prev := ' '
	for i, r := range line {
		if r == '#' && (prev == ',' || unicode.IsSpace(prev)) {
			return line[:i]
		}
		prev = r
	}
	return line
}

// ParseKeys parses "name:key" or "key" entries separated by commas.
// Blank entries and lines starting with '#' are ignored.
func ParseKeys(src string) ([]APIKey, error) {
	var keys []APIKey
	seen := map[string]bool{}
	for i, entry := range strings.Split(src, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" || strings.HasPrefix(entry, "#") {
			continue
		}
		name, value, found := strings.Cut(entry, ":")
		if !found {
			name, value = fmt.Sprintf("key-%d", i+1), entry
		}
		name, value = strings.TrimSpace(name), strings.TrimSpace(value)
		if value == "" {
			return nil, fmt.Errorf("auth: entry %d has an empty key", i+1)
		}
		if len(value) < 16 {
			return nil, fmt.Errorf("auth: key %q is shorter than 16 characters", name)
		}
		if seen[name] {
			return nil, fmt.Errorf("auth: duplicate key name %q", name)
		}
		seen[name] = true
		keys = append(keys, APIKey{Name: name, Value: value})
	}
	return keys, nil
}

var nameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$`)

// Validate checks semantic constraints and returns every problem found.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if _, _, err := net.SplitHostPort(c.Listen); err != nil {
		add("listen: %v", err)
	}
	if c.AdminListen != "" {
		if _, _, err := net.SplitHostPort(c.AdminListen); err != nil {
			add("admin_listen: %v", err)
		}
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		add("log_level: must be debug, info, warn, or error (got %q)", c.LogLevel)
	}
	if c.TLS.Enabled() && (c.TLS.CertFile == "" || c.TLS.KeyFile == "") {
		add("tls: both cert_file and key_file are required")
	}
	switch c.Auth.Mode {
	case "none":
	case "api_keys":
		if len(c.Auth.Keys) == 0 {
			add("auth: mode is api_keys but no keys were found (set %s or auth.keys_file, or set auth.mode to \"none\" explicitly)", c.Auth.KeysEnv)
		}
	default:
		add("auth.mode: must be \"api_keys\" or \"none\" (got %q)", c.Auth.Mode)
	}

	l := c.Limits
	if l.MaxBodyBytes <= 0 || l.MaxResponseBytes <= 0 || l.MaxEventBytes <= 0 {
		add("limits: max_body_bytes, max_response_bytes, and max_event_bytes must be positive")
	}
	if l.MaxConcurrentRequests <= 0 {
		add("limits.max_concurrent_requests: must be positive")
	}
	if l.AdmissionWait < 0 || l.PerKeyRPS < 0 || l.PerKeyBurst < 0 {
		add("limits: admission_wait, per_key_rps, and per_key_burst must not be negative")
	}

	t := c.Timeouts
	for name, d := range map[string]Duration{
		"request": t.Request, "first_token": t.FirstToken, "idle": t.Idle,
		"attempt": t.Attempt, "client_write": t.ClientWrite, "body_read": t.BodyRead,
		"read_header": t.ReadHeader, "idle_conn": t.IdleConn, "shutdown_grace": t.ShutdownGrace,
	} {
		if d <= 0 {
			add("timeouts.%s: must be positive", name)
		}
	}
	if t.ShutdownDelay < 0 {
		add("timeouts.shutdown_delay: must not be negative")
	}

	r := c.Retry
	if r.MaxAttempts < 1 || r.MaxAttempts > 10 {
		add("retry.max_attempts: must be between 1 and 10")
	}
	if r.BaseBackoff <= 0 || r.MaxBackoff < r.BaseBackoff {
		add("retry: base_backoff must be positive and max_backoff >= base_backoff")
	}
	if r.BudgetRatio < 0 || r.BudgetRatio > 1 || r.BudgetMinPerSecond < 0 {
		add("retry: budget_ratio must be in [0,1] and budget_min_per_second >= 0")
	}
	if r.DefaultCooldown <= 0 || r.MaxCooldown < r.DefaultCooldown {
		add("retry: default_cooldown must be positive and max_cooldown >= default_cooldown")
	}
	if r.DailyCooldown <= 0 || r.DailyCooldown.D() > 24*time.Hour {
		add("retry.daily_cooldown: must be positive and at most 24h")
	}

	b := c.Breaker
	if b.FailureThreshold < 1 || b.OpenDuration <= 0 || b.HalfOpenProbes < 1 {
		add("breaker: failure_threshold, open_duration, and half_open_probes must be positive")
	}

	providers := map[string]bool{}
	if len(c.Providers) == 0 {
		add("providers: at least one provider is required")
	}
	for i, p := range c.Providers {
		where := fmt.Sprintf("providers[%d]", i)
		if !nameRE.MatchString(p.Name) {
			add("%s.name: %q is not a valid name", where, p.Name)
		}
		if providers[p.Name] {
			add("%s.name: duplicate provider %q", where, p.Name)
		}
		providers[p.Name] = true
		u, err := url.Parse(p.BaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			add("%s.base_url: must be an absolute http(s) URL (got %q)", where, p.BaseURL)
		} else if u.User != nil {
			add("%s.base_url: must not embed credentials; use api_key_env", where)
		}
		if p.MaxConcurrent < 1 {
			add("%s.max_concurrent: must be positive", where)
		}
		if deref(p.PricePer1KPrompt) < 0 || deref(p.PricePer1KCompletion) < 0 {
			add("%s: prices must not be negative", where)
		}
	}

	models := map[string]bool{}
	if len(c.Models) == 0 {
		add("models: at least one model alias is required")
	}
	for i, m := range c.Models {
		where := fmt.Sprintf("models[%d]", i)
		if !nameRE.MatchString(m.Name) {
			add("%s.name: %q is not a valid model name", where, m.Name)
		}
		if models[m.Name] {
			add("%s.name: duplicate model %q", where, m.Name)
		}
		models[m.Name] = true
		if len(m.Targets) == 0 {
			add("%s.targets: at least one target is required", where)
		}
		withQuality := 0
		for j, tg := range m.Targets {
			if !providers[tg.Provider] {
				add("%s.targets[%d].provider: unknown provider %q", where, j, tg.Provider)
			}
			if strings.TrimSpace(tg.Model) == "" {
				add("%s.targets[%d].model: must not be empty", where, j)
			}
			if deref(tg.PricePer1KPrompt) < 0 || deref(tg.PricePer1KCompletion) < 0 {
				add("%s.targets[%d]: prices must not be negative", where, j)
			}
			if tg.Quality != nil {
				withQuality++
			}
			if o := tg.Timeouts; o != nil {
				for name, d := range map[string]*Duration{"first_token": o.FirstToken, "idle": o.Idle, "attempt": o.Attempt} {
					if d != nil && *d <= 0 {
						add("%s.targets[%d].timeouts.%s: must be positive", where, j, name)
					}
				}
			}
			for name := range tg.Params {
				// Some servers read field names in any case, so "Model" is refused too.
				switch strings.ToLower(name) {
				case "model", "messages", "stream", "stream_options":
					add("%s.targets[%d].params: %q is set by the gateway", where, j, name)
				}
			}
		}
		if withQuality > 0 && withQuality < len(m.Targets) {
			add("%s: quality is set on %d of %d targets; set it on every target or on none", where, withQuality, len(m.Targets))
		}
		if m.HedgeAfter < 0 {
			add("%s.hedge_after: must not be negative", where)
		}
		if m.Goal != "" && !validGoal(m.Goal) {
			add("%s.goal: must be fastest, cheapest, or best (got %q)", where, m.Goal)
		}
	}
	// Names made from request_goals must not clash with any model name.
	for i, m := range c.Models {
		seen := map[string]bool{}
		for j, goal := range m.RequestGoals {
			where := fmt.Sprintf("models[%d].request_goals[%d]", i, j)
			if !validGoal(goal) {
				add("%s: must be fastest, cheapest, or best (got %q)", where, goal)
				continue
			}
			if seen[goal] {
				add("%s: duplicate goal %q", where, goal)
				continue
			}
			seen[goal] = true
			name := GoalName(m.Name, goal)
			if !nameRE.MatchString(name) {
				add("%s: %q is not a valid model name", where, name)
			} else if models[name] {
				add("%s: model name %q is already in use", where, name)
			}
			models[name] = true
		}
	}
	return errors.Join(errs...)
}

// hedgeWarning says why hedge_after can have no effect on m, or "".
func (c *Config) hedgeWarning(m Model) string {
	if m.HedgeAfter <= 0 {
		return ""
	}
	distinct := map[[2]string]bool{}
	for _, t := range m.Targets {
		distinct[[2]string{t.Provider, t.Model}] = true
	}
	switch {
	case len(distinct) < 2:
		return "there is no second target to ask"
	case c.Retry.MaxAttempts < 2:
		return "retry.max_attempts allows one attempt only"
	}
	return ""
}

// Warnings lists settings that are valid but probably not what was meant.
// Prices only matter to models that can be routed by GoalCheapest, and
// quality only to those that can be routed by GoalBest.
func (c *Config) Warnings() []string {
	var out []string
	for _, m := range c.Models {
		if why := c.hedgeWarning(m); why != "" {
			out = append(out, fmt.Sprintf("model %q: hedge_after has no effect: %s", m.Name, why))
		}
		goals := map[string]bool{m.Goal: true}
		for _, g := range m.RequestGoals {
			goals[g] = true
		}
		if goals[GoalCheapest] {
			var unknown []string
			known := 0
			for _, t := range m.Targets {
				if c.TargetPrice(t).Known {
					known++
				} else {
					unknown = append(unknown, t.Provider+"/"+t.Model)
				}
			}
			switch {
			case known == 0:
				out = append(out, fmt.Sprintf("model %q: no target has a known price, so \"cheapest\" ranks by speed alone", m.Name))
			case len(unknown) > 0:
				out = append(out, fmt.Sprintf("model %q: no price for %s; under \"cheapest\" it is tried after every priced target",
					m.Name, strings.Join(unknown, ", ")))
			}
			byProvider := map[string][]string{}
			for _, t := range m.Targets {
				if t.PricePer1KPrompt == nil && t.PricePer1KCompletion == nil {
					byProvider[t.Provider] = append(byProvider[t.Provider], t.Model)
				}
			}
			for _, p := range c.Providers {
				shared := byProvider[p.Name]
				if len(shared) > 1 && (p.PricePer1KPrompt != nil || p.PricePer1KCompletion != nil) {
					out = append(out, fmt.Sprintf("model %q: %s of provider %q share the provider's price; set each target's own price",
						m.Name, strings.Join(shared, ", "), p.Name))
				}
			}
		}
		if goals[GoalBest] && len(m.Targets) > 0 && m.Targets[0].Quality == nil {
			out = append(out, fmt.Sprintf("model %q: no target has a quality, so \"best\" ranks by speed alone", m.Name))
		}
	}
	return out
}

// IsLoopback reports whether addr ("host:port") binds only to loopback.
func IsLoopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
