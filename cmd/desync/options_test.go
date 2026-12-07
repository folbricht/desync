package main

import (
	"runtime"
	"testing"
	"time"

	"github.com/folbricht/desync"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const defaultErrorRetry = 3
const DefaultErrorRetryBaseInterval = 500 * time.Millisecond

// parseStoreOptions returns the options a command would get with the given
// arguments and config.
func parseStoreOptions(t *testing.T, args []string, config string) cmdStoreOptions {
	t.Helper()
	loadConfig(t, config)
	var opt cmdStoreOptions
	cmd := &cobra.Command{}
	addStoreOptions(&opt, cmd.Flags())
	cmd.SetArgs(append([]string{}, args...))
	require.NoError(t, cmd.Execute())
	return opt
}

// mergedStoreOptions returns the options for a store that's in the config, and for
// one that isn't.
func mergedStoreOptions(t *testing.T, args []string, config string) (hit, miss desync.StoreOptions) {
	t.Helper()
	opt := parseStoreOptions(t, args, config)
	configOptions, err := cfg.GetStoreOptionsFor("/store/20230901")
	require.NoError(t, err)
	hit = opt.MergedWith(configOptions)
	configOptions, err = cfg.GetStoreOptionsFor("/missingStore")
	require.NoError(t, err)
	return hit, opt.MergedWith(configOptions)
}

func TestErrorRetryOptions(t *testing.T) {
	for _, test := range []struct {
		name                  string
		args                  []string
		cfgFileContent        string
		errorRetryStoreHit    int
		errorRetryStoreMiss   int
		baseIntervalStoreHit  time.Duration
		baseIntervalStoreMiss time.Duration
	}{
		{"Config with the error retry and base interval set",
			nil,
			`{"store-options": {"/store/*/":{"error-retry": 20, "error-retry-base-interval": 250000000}}}`,
			20, defaultErrorRetry, 250000000, DefaultErrorRetryBaseInterval,
		},
		{"Error retry and base interval via command line args",
			[]string{"--error-retry", "10", "--error-retry-base-interval", "1s"},
			`{"store-options": {"/store/*/":{"error-retry": 20, "error-retry-base-interval": 250000000}}}`,
			10, 10, 1000000000, 1000000000,
		},
		{"Config without error retry nor base interval",
			nil,
			`{"store-options": {"/store/*/":{"uncompressed": true}}}`,
			defaultErrorRetry, defaultErrorRetry, DefaultErrorRetryBaseInterval, DefaultErrorRetryBaseInterval,
		},
		{"Config with default error retry and base interval",
			nil,
			`{"store-options": {"/store/*/":{"error-retry": 3, "error-retry-base-interval": 500000000}}}`,
			defaultErrorRetry, defaultErrorRetry, DefaultErrorRetryBaseInterval, DefaultErrorRetryBaseInterval,
		},
		{"Config that disables error retry and base interval",
			nil,
			`{"store-options": {"/store/*/":{"error-retry": 0, "error-retry-base-interval": 0}}}`,
			0, defaultErrorRetry, 0, DefaultErrorRetryBaseInterval,
		},
		{"Disables error retry and base interval via command line args",
			[]string{"--error-retry", "0", "--error-retry-base-interval", "0"},
			`{"store-options": {"/store/*/":{"error-retry": 20, "error-retry-base-interval": 250000000}}}`,
			0, 0, 0, 0,
		},
		{"Force the default values via command line args",
			[]string{"--error-retry", "3", "--error-retry-base-interval", "500ms"},
			`{"store-options": {"/store/*/":{"error-retry": 20, "error-retry-base-interval": 750000000}}}`,
			defaultErrorRetry, defaultErrorRetry, DefaultErrorRetryBaseInterval, DefaultErrorRetryBaseInterval,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			hit, miss := mergedStoreOptions(t, test.args, test.cfgFileContent)
			require.Equal(t, test.errorRetryStoreHit, hit.ErrorRetry)
			require.Equal(t, test.baseIntervalStoreHit, hit.ErrorRetryBaseInterval)
			require.Equal(t, test.errorRetryStoreMiss, miss.ErrorRetry)
			require.Equal(t, test.baseIntervalStoreMiss, miss.ErrorRetryBaseInterval)
		})
	}
}

func TestStoreOptionsValidate(t *testing.T) {
	for _, test := range []struct {
		name    string
		opt     cmdStoreOptions
		wantErr string
	}{
		{"defaults", cmdStoreOptions{n: 10}, ""},
		{"TLS client auth", cmdStoreOptions{n: 10, clientCert: "c", clientKey: "k"}, ""},
		{"key without cert", cmdStoreOptions{n: 10, clientKey: "k"}, "--client-key and --client-cert"},
		{"cert without key", cmdStoreOptions{n: 10, clientCert: "c"}, "--client-key and --client-cert"},
		{"zero concurrency", cmdStoreOptions{n: 0}, "--concurrency"},
		{"adaptive concurrency", cmdStoreOptions{n: -1}, ""},
		{"negative concurrency", cmdStoreOptions{n: -2}, "--concurrency"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.opt.validate()
			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

// The concurrency flag carries a default rather than a zero value, so the
// merge has to tell "not given" from "given as 10" to let a config file set it.
func TestConcurrencyOption(t *testing.T) {
	const defaultConcurrency = 10
	for _, test := range []struct {
		name           string
		args           []string
		cfgFileContent string
		storeHit       int
		storeMiss      int
	}{
		{"config sets the concurrency",
			nil,
			`{"store-options": {"/store/*/":{"n": 50}}}`,
			50, defaultConcurrency,
		},
		{"the flag overrides the config",
			[]string{"--concurrency", "20"},
			`{"store-options": {"/store/*/":{"n": 50}}}`,
			20, 20,
		},
		{"the flag set to the default still overrides",
			[]string{"--concurrency", "10"},
			`{"store-options": {"/store/*/":{"n": 50}}}`,
			defaultConcurrency, defaultConcurrency,
		},
		{"config without a concurrency",
			nil,
			`{"store-options": {"/store/*/":{"uncompressed": true}}}`,
			defaultConcurrency, defaultConcurrency,
		},
		{"a config concurrency no store could use is ignored",
			nil,
			`{"store-options": {"/store/*/":{"n": -2}}}`,
			defaultConcurrency, defaultConcurrency,
		},
		{"config sets an adaptive concurrency",
			nil,
			`{"store-options": {"/store/*/":{"n": -1}}}`,
			desync.AdaptiveConcurrency, defaultConcurrency,
		},
		{"the flag sets an adaptive concurrency",
			[]string{"--concurrency", "-1"},
			`{"store-options": {"/store/*/":{"n": 50}}}`,
			desync.AdaptiveConcurrency, desync.AdaptiveConcurrency,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			hit, miss := mergedStoreOptions(t, test.args, test.cfgFileContent)
			require.Equal(t, test.storeHit, hit.N)
			require.Equal(t, test.storeMiss, miss.N)
		})
	}
}

func TestServerOptionsValidate(t *testing.T) {
	for _, test := range []struct {
		name    string
		opt     cmdServerOptions
		wantErr string
	}{
		{"no TLS, no mTLS", cmdServerOptions{}, ""},
		{"TLS only", cmdServerOptions{cert: "c", key: "k"}, ""},
		{"TLS with mutualTLS and clientCA", cmdServerOptions{cert: "c", key: "k", mutualTLS: true, clientCA: "ca"}, ""},
		{"key without cert", cmdServerOptions{key: "k"}, "--key and --cert"},
		{"cert without key", cmdServerOptions{cert: "c"}, "--key and --cert"},
		{"mutualTLS without TLS", cmdServerOptions{mutualTLS: true}, "--mutual-tls requires --cert and --key"},
		{"mutualTLS without clientCA", cmdServerOptions{cert: "c", key: "k", mutualTLS: true}, "--mutual-tls requires --client-ca"},
		{"clientCA without TLS", cmdServerOptions{clientCA: "ca"}, "--client-ca requires --cert"},
		{"clientCA without mutualTLS", cmdServerOptions{cert: "c", key: "k", clientCA: "ca"}, "--client-ca requires --mutual-tls"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.opt.validate()
			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), test.wantErr)
		})
	}
}

func TestStringOptions(t *testing.T) {
	for _, test := range []struct {
		name                string
		args                []string
		cfgFileContent      string
		clientCertStoreHit  string
		clientCertStoreMiss string
		clientKeyStoreHit   string
		clientKeyStoreMiss  string
		caCertStoreHit      string
		caCertStoreMiss     string
	}{
		{"Config with options set",
			nil,
			`{"store-options": {"/store/*/":{"client-cert": "/foo", "client-key": "/bar", "ca-cert": "/baz"}}}`,
			"/foo", "", "/bar", "", "/baz", "",
		},
		{"Configs set via command line args",
			[]string{"--client-cert", "/aa/bb", "--client-key", "/another", "--ca-cert", "/ca"},
			`{"store-options": {"/store/*/":{"client-cert": "/foo", "client-key": "/bar", "ca-cert": "/baz"}}}`,
			"/aa/bb", "/aa/bb", "/another", "/another", "/ca", "/ca",
		},
		{"Config without any of those string options set",
			nil,
			`{"store-options": {"/store/*/":{"uncompressed": true}}}`,
			"", "", "", "", "", "",
		},
		{"Disable values from CLI args",
			[]string{"--client-cert", "", "--client-key", "", "--ca-cert", ""},
			`{"store-options": {"/store/*/":{"client-cert": "/foo", "client-key": "/bar", "ca-cert": "/baz"}}}`,
			"", "", "", "", "", "",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			hit, miss := mergedStoreOptions(t, test.args, test.cfgFileContent)
			require.Equal(t, test.clientCertStoreHit, hit.ClientCert)
			require.Equal(t, test.clientKeyStoreHit, hit.ClientKey)
			require.Equal(t, test.caCertStoreHit, hit.CACert)
			require.Equal(t, test.clientCertStoreMiss, miss.ClientCert)
			require.Equal(t, test.clientKeyStoreMiss, miss.ClientKey)
			require.Equal(t, test.caCertStoreMiss, miss.CACert)
		})
	}
}

func TestTrustInsecureOption(t *testing.T) {
	for _, test := range []struct {
		name                   string
		args                   []string
		cfgFileContent         string
		trustInsecureStoreHit  bool
		trustInsecureStoreMiss bool
	}{
		{"Config enables trust-insecure, no CLI flag",
			nil,
			`{"store-options": {"/store/*/":{"trust-insecure": true}}}`,
			true, false,
		},
		{"Config enables trust-insecure, CLI explicitly disables it",
			[]string{"--trust-insecure=false"},
			`{"store-options": {"/store/*/":{"trust-insecure": true}}}`,
			false, false,
		},
		{"Config without trust-insecure, CLI enables it",
			[]string{"--trust-insecure"},
			`{"store-options": {"/store/*/":{"uncompressed": true}}}`,
			true, true,
		},
		{"Config without trust-insecure, no CLI flag",
			nil,
			`{"store-options": {"/store/*/":{"uncompressed": true}}}`,
			false, false,
		},
		{"Config disables trust-insecure, CLI enables it",
			[]string{"--trust-insecure"},
			`{"store-options": {"/store/*/":{"trust-insecure": false}}}`,
			true, true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			hit, miss := mergedStoreOptions(t, test.args, test.cfgFileContent)
			require.Equal(t, test.trustInsecureStoreHit, hit.TrustInsecure)
			require.Equal(t, test.trustInsecureStoreMiss, miss.TrustInsecure)
		})
	}
}

// Commands run enough workers for an adaptive store to reach its maximum,
// whether the flag or the config asked for it.
func TestStoreWorkers(t *testing.T) {
	for _, test := range []struct {
		name      string
		args      []string
		locations []string
		want      int
	}{
		{"default", nil, []string{"https://other/"}, 10},
		{"flag", []string{"-n", "20"}, []string{"https://store/a/"}, 20},
		{"adaptive flag", []string{"-n", "-1"}, []string{"https://other/"}, desync.MaxAdaptiveConcurrency},
		{"adaptive flag, local stores", []string{"-n", "-1"}, []string{"/other/", "/store/a/"}, runtime.GOMAXPROCS(0)},
		{"adaptive flag, no location", []string{"-n", "-1"}, []string{""}, runtime.GOMAXPROCS(0)},
		{"adaptive in the config", nil, []string{"https://other/", "https://store/a/"}, desync.MaxAdaptiveConcurrency},
		{"adaptive in the config of a group member", nil, []string{"https://other/|https://store/a/"}, desync.MaxAdaptiveConcurrency},
		{"adaptive in the config of a local store", nil, []string{"https://other/", "/store/a/"}, 10},
		{"adaptive in the config, overridden by the flag", []string{"-n", "20"}, []string{"https://store/a/"}, 20},
		{"no location", nil, []string{""}, 10},
	} {
		t.Run(test.name, func(t *testing.T) {
			opt := parseStoreOptions(t, test.args, `{"store-options": {"/store/*/":{"n": -1}, "https://store/*/":{"n": -1}}}`)
			workers, err := opt.storeWorkers(test.locations...)
			require.NoError(t, err)
			assert.Equal(t, test.want, workers)
		})
	}
}

func TestCPUWorkers(t *testing.T) {
	assert.Equal(t, 20, cmdStoreOptions{n: 20}.cpuWorkers())
	assert.Equal(t, runtime.GOMAXPROCS(0), cmdStoreOptions{n: desync.AdaptiveConcurrency}.cpuWorkers())
}
