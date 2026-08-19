package config

import (
	"strings"
	"testing"
)

const validDSN = "postgres://user:secret@localhost:5432/contacts?sslmode=disable"

func setEnv(t *testing.T, values map[string]string) {
	t.Helper()
	// t.Setenv restores the previous value automatically and marks the test as
	// unable to run in parallel, which is correct here since the process
	// environment is global state.
	t.Setenv("DATABASE_URL", validDSN)
	for k, v := range values {
		t.Setenv(k, v)
	}
}

func TestLoad_Defaults(t *testing.T) {
	setEnv(t, nil)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.HTTPPort != "8080" {
		t.Errorf("HTTPPort = %q, want 8080", cfg.HTTPPort)
	}
	if cfg.RequestTimeout.Seconds() != 15 {
		t.Errorf("RequestTimeout = %v, want 15s", cfg.RequestTimeout)
	}
	// The defaults must themselves satisfy the cross-field rules, or a service
	// started with no configuration at all would refuse to boot.
	if cfg.WriteTimeout <= cfg.RequestTimeout {
		t.Error("default WriteTimeout is not greater than RequestTimeout")
	}
	if cfg.DBStatementTimeout >= cfg.RequestTimeout {
		t.Error("default DB_STATEMENT_TIMEOUT is not less than REQUEST_TIMEOUT")
	}
}

func TestLoad_RequiresDatabaseURL(t *testing.T) {
	t.Setenv("DATABASE_URL", "")

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil; the service must refuse to start without DATABASE_URL")
	}
	if !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Errorf("error does not mention DATABASE_URL: %v", err)
	}
}

func TestLoad_RejectsInvalidDatabaseURL(t *testing.T) {
	tests := []struct {
		name string
		dsn  string
	}{
		{"wrong scheme", "mysql://user:pass@localhost:3306/contacts"},
		{"no host", "postgres:///contacts"},
		{"no database name", "postgres://user:pass@localhost:5432/"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", tc.dsn)

			_, err := Load()
			if err == nil {
				t.Fatalf("Load() accepted an invalid DSN: %q", tc.dsn)
			}
			// The error must not echo the DSN, which contains a password.
			if strings.Contains(err.Error(), "pass") {
				t.Errorf("configuration error leaks credentials: %v", err)
			}
		})
	}
}

// TestLoad_ReportsEveryErrorAtOnce checks the fix-one-restart-discover-the-next
// problem: a misconfigured deployment should learn about all of its problems in
// one go.
func TestLoad_ReportsEveryErrorAtOnce(t *testing.T) {
	setEnv(t, map[string]string{
		"LOG_LEVEL":               "verbose", // invalid
		"LOG_FORMAT":              "xml",     // invalid
		"DB_MAX_OPEN_CONNECTIONS": "0",       // invalid
	})

	_, err := Load()
	if err == nil {
		t.Fatal("Load() error = nil, want a validation error")
	}

	message := err.Error()
	for _, want := range []string{"LOG_LEVEL", "LOG_FORMAT", "DB_MAX_OPEN_CONNECTIONS"} {
		if !strings.Contains(message, want) {
			t.Errorf("error does not mention %s; only some problems were reported:\n%v", want, err)
		}
	}
}

// TestLoad_RejectsTyposRatherThanSilentlyDefaulting is the case that causes
// real production surprises: DB_MAX_OPEN_CONNECTIONS=2O (letter O). Falling
// back to a default would leave the service running with settings nobody chose.
func TestLoad_RejectsTyposRatherThanSilentlyDefaulting(t *testing.T) {
	tests := map[string]string{
		"DB_MAX_OPEN_CONNECTIONS": "2O",
		"REQUEST_TIMEOUT":         "15 seconds",
		"RATE_LIMIT_ENABLED":      "yes-please",
		"RATE_LIMIT_RPS":          "fifty",
	}

	for key, badValue := range tests {
		t.Run(key, func(t *testing.T) {
			setEnv(t, map[string]string{key: badValue})

			_, err := Load()
			if err == nil {
				t.Fatalf("Load() silently ignored an unparseable %s=%q", key, badValue)
			}
			if !strings.Contains(err.Error(), key) {
				t.Errorf("error does not name the offending variable %s: %v", key, err)
			}
		})
	}
}

// TestLoad_CrossFieldValidation covers the misconfigurations that produce a
// service which starts happily and then behaves pathologically under load.
func TestLoad_CrossFieldValidation(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantHas string
	}{
		{
			// The handler could never write its own 504; clients would see a
			// bare connection reset instead.
			name:    "write timeout not greater than request timeout",
			env:     map[string]string{"WRITE_TIMEOUT": "10s", "REQUEST_TIMEOUT": "15s"},
			wantHas: "WRITE_TIMEOUT",
		},
		{
			// A slow query would hold a pooled connection for the whole
			// request rather than being killed by PostgreSQL first.
			name:    "statement timeout not less than request timeout",
			env:     map[string]string{"DB_STATEMENT_TIMEOUT": "20s", "REQUEST_TIMEOUT": "15s"},
			wantHas: "DB_STATEMENT_TIMEOUT",
		},
		{
			// Background jobs would starve HTTP requests of connections.
			name: "workers exceed the connection pool",
			env: map[string]string{
				"ENRICHMENT_WORKERS": "30", "DB_MAX_OPEN_CONNECTIONS": "10",
			},
			wantHas: "ENRICHMENT_WORKERS",
		},
		{
			name:    "min connections exceed max",
			env:     map[string]string{"DB_MIN_CONNECTIONS": "50", "DB_MAX_OPEN_CONNECTIONS": "10"},
			wantHas: "DB_MIN_CONNECTIONS",
		},
		{
			name:    "admin port collides with the API port",
			env:     map[string]string{"ADMIN_PORT": "8080", "HTTP_PORT": "8080"},
			wantHas: "ADMIN_PORT",
		},
		{
			name:    "max backoff below base backoff",
			env:     map[string]string{"ENRICHMENT_BASE_BACKOFF": "1m", "ENRICHMENT_MAX_BACKOFF": "5s"},
			wantHas: "ENRICHMENT_MAX_BACKOFF",
		},
		{
			name:    "simulated failure rate out of range",
			env:     map[string]string{"ENRICHMENT_SIMULATED_FAILURE_RATE": "1.5"},
			wantHas: "ENRICHMENT_SIMULATED_FAILURE_RATE",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			setEnv(t, tc.env)

			_, err := Load()
			if err == nil {
				t.Fatal("Load() accepted a dangerous configuration")
			}
			if !strings.Contains(err.Error(), tc.wantHas) {
				t.Errorf("error does not mention %s: %v", tc.wantHas, err)
			}
		})
	}
}

// TestRedactDatabaseURL is a credential-leak guard. The config is logged at
// startup, so a failure here writes a database password into the log pipeline.
func TestRedactDatabaseURL(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"standard dsn", "postgres://user:supersecret@localhost:5432/contacts"},
		{"password with symbols", "postgres://user:p%40ss%3Aw0rd@host:5432/db"},
		{"unparseable", "://not a url at all"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := RedactDatabaseURL(tc.input)
			for _, secret := range []string{"supersecret", "p%40ss", "w0rd"} {
				if strings.Contains(got, secret) {
					t.Errorf("redacted URL still contains the password: %q", got)
				}
			}
		})
	}
}

// TestConfigStringRedactsCredentials covers the actual logging call site, not
// just the helper it uses.
func TestConfigStringRedactsCredentials(t *testing.T) {
	setEnv(t, nil)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if strings.Contains(cfg.String(), "secret") {
		t.Errorf("Config.String() leaks the database password: %s", cfg.String())
	}
}
