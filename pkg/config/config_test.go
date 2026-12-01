package proxyconfig

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/model"

	"github.com/pvlltvk/proxeus/pkg/servergroup"
)

func TestConfigFromFile(t *testing.T) {
	file, err := os.CreateTemp(os.TempDir(), "")
	if err != nil {
		t.Errorf("Could not create temp file:")
	}

	fileContents := `
tls_server_config:
  cert_file: "server.crt"
  key_file : "server.key"
  client_auth_type : "VerifyClientCertIfGiven"
  client_ca_file : "tls-ca-chain.pem"
`
	if _, err := file.Write([]byte(fileContents)); err != nil {
		t.Fatal(err)
	}
	configFilePath := file.Name()

	cfg, err := ConfigFromFile(configFilePath)
	if err != nil {
		t.Errorf("Error was not nil: %+v", err)
	}

	if cfg.WebConfig.TLSCertPath != "server.crt" {
		t.Errorf("Invalid TLSKeypath. Expected 'server.crt', Got '%s'", cfg.WebConfig.TLSCertPath)
	}
	if cfg.WebConfig.TLSKeyPath != "server.key" {
		t.Errorf("Invalid TLSCertPath. Expected 'server.key', Got '%s'", cfg.WebConfig.TLSKeyPath)
	}
	if cfg.WebConfig.ClientAuth != "VerifyClientCertIfGiven" {
		t.Errorf("Invalid ClientAuth. Expected 'VerifyClientCertIfGiven', Got '%s'", cfg.WebConfig.ClientAuth)
	}
	if cfg.WebConfig.ClientCAs != "tls-ca-chain.pem" {
		t.Errorf("Invalid ClientCAs. Expected 'tls-ca-chain.pem', Got '%s'", cfg.WebConfig.ClientCAs)
	}
}

func TestConfigFromBytesRejectsLabelCollision(t *testing.T) {
	const collide = `
proxeus:
  cross_group_dedup: %t
  server_groups:
    - static_configs: [{targets: [a:9090]}]
      labels: {backend: same}
    - static_configs: [{targets: [b:9090]}]
      labels: {backend: same}
`
	if _, err := ConfigFromBytes([]byte(fmt.Sprintf(collide, true))); err == nil {
		t.Error("colliding server_group labels were accepted with cross_group_dedup on")
	}
	// Without dedup a collision is only a provenance concern, and ApplyConfig
	// warns about it -- loading must still succeed.
	if _, err := ConfigFromBytes([]byte(fmt.Sprintf(collide, false))); err != nil {
		t.Errorf("collision without cross_group_dedup was rejected: %v", err)
	}
}

func TestConfigFromBytesValidates(t *testing.T) {
	if _, err := ConfigFromBytes([]byte("proxeus:\n  cross_group_dedup_metadata: true\n")); err == nil {
		t.Error("cross_group_dedup_metadata without cross_group_dedup was accepted")
	}
	if _, err := ConfigFromBytes([]byte("proxeus:\n  cross_group_partial_response: true\n")); err == nil {
		t.Error("cross_group_partial_response without cross_group_dedup was accepted")
	}
	if _, err := ConfigFromBytes([]byte("proxeus:\n  cross_group_dedup: true\n  cross_group_dedup_metadata: true\n")); err != nil {
		t.Errorf("valid config was rejected: %v", err)
	}
}

func TestConfigFromBytesValidatesIgnoreLabels(t *testing.T) {
	if _, err := ConfigFromBytes([]byte(
		"proxeus:\n  cross_group_dedup_ignore_labels: [tenant_id]\n",
	)); err == nil {
		t.Error("cross_group_dedup_ignore_labels without cross_group_dedup was accepted")
	}
	if _, err := ConfigFromBytes([]byte(
		"proxeus:\n  cross_group_dedup: true\n  cross_group_dedup_ignore_labels: [__name__]\n",
	)); err == nil {
		t.Error("cross_group_dedup_ignore_labels containing __name__ was accepted")
	}
	if _, err := ConfigFromBytes([]byte(
		"proxeus:\n  cross_group_dedup: true\n  cross_group_dedup_ignore_labels: [receive_replica, tenant_id]\n",
	)); err != nil {
		t.Errorf("valid cross_group_dedup_ignore_labels config was rejected: %v", err)
	}
}

func TestConfigFromBytesFillGapsDefault(t *testing.T) {
	for _, tc := range []struct {
		yaml string
		want bool
	}{
		{"", true},
		{"proxeus:\n  cross_group_dedup: true\n", true},
		{"proxeus:\n  cross_group_dedup: true\n  cross_group_dedup_fill_gaps: false\n", false},
	} {
		cfg, err := ConfigFromBytes([]byte(tc.yaml))
		if err != nil {
			t.Fatalf("%q: %v", tc.yaml, err)
		}
		if cfg.CrossGroupDedupFillGaps != tc.want {
			t.Errorf("%q: CrossGroupDedupFillGaps = %t, want %t", tc.yaml, cfg.CrossGroupDedupFillGaps, tc.want)
		}
	}
	if _, err := ConfigFromBytes([]byte(
		"proxeus:\n  cross_group_dedup: true\n  cross_group_dedup_fill_gaps: false\n  cross_group_dedup_gap: 30s\n",
	)); err == nil {
		t.Error("cross_group_dedup_gap with fill gaps turned off was accepted")
	}
}

func TestConfigFromBytesGroupTimeoutDefault(t *testing.T) {
	const tmpl = `
proxeus:
  cross_group_dedup: true
  cross_group_partial_response: %t
  server_groups:
    - name: a
      labels: {backend: a}
%s`
	for _, tc := range []struct {
		name    string
		partial bool
		timeout string
		want    time.Duration
	}{
		{"absent with partial response", true, "", 30 * time.Second},
		{"absent without partial response", false, "", 0},
		{"explicit zero with partial response", true, "      timeout: 0s\n", 0},
		{"explicit value", true, "      timeout: 5s\n", 5 * time.Second},
		{"explicit value without partial response", false, "      timeout: 5s\n", 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := ConfigFromBytes([]byte(fmt.Sprintf(tmpl, tc.partial, tc.timeout)))
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.ServerGroups[0].Timeout; got != tc.want {
				t.Fatalf("timeout = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestConfigFromBytesOverlapProbe(t *testing.T) {
	const dedup = "proxeus:\n  cross_group_dedup: true\n"
	for _, tc := range []struct {
		name string
		yaml string
		want OverlapProbeConfig
	}{
		{"defaults", dedup, OverlapProbeConfig{Interval: 5 * time.Minute, Selector: "up", By: []string{"job", "instance"}}},
		{
			"override",
			dedup + "  cross_group_overlap_probe:\n    interval: 1m\n    selector: 'up{job!=\"\"}'\n    by: [job]\n",
			OverlapProbeConfig{Interval: time.Minute, Selector: `up{job!=""}`, By: []string{"job"}},
		},
		{
			"interval only keeps the other defaults",
			dedup + "  cross_group_overlap_probe:\n    interval: 30s\n",
			OverlapProbeConfig{Interval: 30 * time.Second, Selector: "up", By: []string{"job", "instance"}},
		},
		{
			"zero interval disables",
			dedup + "  cross_group_overlap_probe:\n    interval: 0s\n",
			OverlapProbeConfig{Interval: 0, Selector: "up", By: []string{"job", "instance"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := ConfigFromBytes([]byte(tc.yaml))
			if err != nil {
				t.Fatal(err)
			}
			got := cfg.CrossGroupOverlapProbe
			if got.Interval != tc.want.Interval || got.Selector != tc.want.Selector || strings.Join(got.By, ",") != strings.Join(tc.want.By, ",") {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}

	for _, tc := range []struct{ name, block string }{
		{"unparsable selector", "    selector: 'up{'\n"},
		{"not a vector selector", "    selector: 'sum(up)'\n"},
		{"range selector", "    selector: 'up[5m]'\n"},
		{"only empty-matching matchers", "    selector: '{job=~\".*\"}'\n"},
		{"empty by", "    by: []\n"},
		{"empty label in by", "    by: [job, '']\n"},
		{"negative interval", "    interval: -1m\n"},
		{"unknown key", "    intervall: 1m\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ConfigFromBytes([]byte(dedup + "  cross_group_overlap_probe:\n" + tc.block)); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}

func TestOverlapProbeQuery(t *testing.T) {
	for _, tc := range []struct {
		cfg  OverlapProbeConfig
		want string
	}{
		{DefaultOverlapProbeConfig, `count by (job, instance) (up)`},
		{OverlapProbeConfig{Selector: `up{job!=""}`, By: []string{"job", "not-a-label"}}, `count by (job, "not-a-label") (up{job!=""})`},
	} {
		if got := tc.cfg.Query(); got != tc.want {
			t.Errorf("got %s, want %s", got, tc.want)
		}
	}
}

func TestConfigFromBytesRejectsWriteSide(t *testing.T) {
	for _, raw := range []string{
		"rule_files: ['*.rules']\n",
		"remote_write:\n  - url: http://localhost:8083/receive\n",
		"alerting:\n  alertmanagers:\n    - static_configs:\n        - targets: ['am:9093']\n",
	} {
		if _, err := ConfigFromBytes([]byte(raw)); err == nil {
			t.Errorf("%q was accepted", raw)
		}
	}
}

func TestAuthConfig(t *testing.T) {
	cfg, err := ConfigFromBytes([]byte("proxeus:\n  server_groups: []\n"))
	if err != nil {
		t.Fatalf("ConfigFromBytes: %v", err)
	}
	if cfg.Auth != nil {
		t.Fatalf("Auth = %+v, want nil when there is no auth block", cfg.Auth)
	}

	cfg, err = ConfigFromBytes([]byte(`
proxeus:
  auth:
    trusted_header:
      user_header: X-Forwarded-User
      trusted_proxies: [127.0.0.1/32]
`))
	if err != nil {
		t.Fatalf("ConfigFromBytes: %v", err)
	}
	if cfg.Auth == nil || cfg.Auth.TrustedHeader.UserHeader != "X-Forwarded-User" {
		t.Fatalf("Auth = %+v, want the trusted_header provider", cfg.Auth)
	}

	if _, err := ConfigFromBytes([]byte("proxeus:\n  auth: {}\n")); err == nil {
		t.Fatal("an auth block with no provider was accepted")
	}
}

// Config.String() is what /api/v1/status/config serves, so the basic auth
// hashes must not survive the round trip -- they are offline-crackable.
func TestAuthConfigRedactsPasswordHashes(t *testing.T) {
	const hash = "$2a$10$nRYmVvmznzCXqV9O7Bq/beEBbTBlv7GVEt9gyhqiGt.lZdBYcojHK"

	cfg, err := ConfigFromBytes([]byte("proxeus:\n  auth:\n    basic:\n      users:\n        alice: " + hash + "\n"))
	if err != nil {
		t.Fatalf("ConfigFromBytes: %v", err)
	}

	rendered := cfg.String()
	if strings.Contains(rendered, hash) {
		t.Fatalf("rendered config contains the password hash:\n%s", rendered)
	}
	if !strings.Contains(rendered, "<secret>") {
		t.Fatalf("rendered config does not mark the password as a secret:\n%s", rendered)
	}
}

// The cross-group flags only affect the fan-out/dedup machinery, so each one
// requires cross_group_dedup. cross_group_exact especially: without
// dedup the raw fan-out returns both groups' series and the locally computed
// aggregate double-counts exactly as before.
func TestProxeusConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     ProxeusConfig
		wantErr bool
	}{
		{name: "nothing enabled", cfg: ProxeusConfig{}},
		{name: "dedup alone", cfg: ProxeusConfig{CrossGroupDedup: true}},
		{name: "exact without dedup", cfg: ProxeusConfig{CrossGroupExact: true}, wantErr: true},
		{name: "exact with dedup", cfg: ProxeusConfig{CrossGroupDedup: true, CrossGroupExact: true}},
		{name: "dedup_metadata without dedup", cfg: ProxeusConfig{CrossGroupDedupMetadata: true}, wantErr: true},
		{name: "partial_response without dedup", cfg: ProxeusConfig{CrossGroupPartialResponse: true}, wantErr: true},
		{
			name:    "ignore_labels without dedup",
			cfg:     ProxeusConfig{CrossGroupDedupIgnoreLabels: []string{"tenant_id"}},
			wantErr: true,
		},
		{
			name: "ignore_labels with dedup",
			cfg:  ProxeusConfig{CrossGroupDedup: true, CrossGroupDedupIgnoreLabels: []string{"receive_replica", "tenant_id"}},
		},
		{
			name:    "ignore_labels rejects __name__",
			cfg:     ProxeusConfig{CrossGroupDedup: true, CrossGroupDedupIgnoreLabels: []string{"__name__"}},
			wantErr: true,
		},
		{
			name:    "ignore_labels rejects empty name",
			cfg:     ProxeusConfig{CrossGroupDedup: true, CrossGroupDedupIgnoreLabels: []string{""}},
			wantErr: true,
		},
		{
			name:    "ignore_labels rejects duplicates",
			cfg:     ProxeusConfig{CrossGroupDedup: true, CrossGroupDedupIgnoreLabels: []string{"tenant_id", "tenant_id"}},
			wantErr: true,
		},
		{
			name:    "ignore_labels rejects invalid label name",
			cfg:     ProxeusConfig{CrossGroupDedup: true, CrossGroupDedupIgnoreLabels: []string{"\xff"}},
			wantErr: true,
		},
		{
			name: "ignore_labels allows a name that overlaps a group labels key",
			cfg: ProxeusConfig{
				CrossGroupDedup:             true,
				CrossGroupDedupIgnoreLabels: []string{"backend"},
				ServerGroups: []*servergroup.Config{
					{Labels: model.LabelSet{"backend": "sg0"}},
					{Labels: model.LabelSet{"backend": "sg1"}},
				},
			},
		},
		{
			name: "fill_gaps without dedup",
			cfg:  ProxeusConfig{CrossGroupDedupFillGaps: true},
		},
		{
			name: "fill_gaps with dedup",
			cfg:  ProxeusConfig{CrossGroupDedup: true, CrossGroupDedupFillGaps: true},
		},
		{
			name: "gap without fill_gaps",
			cfg: ProxeusConfig{
				CrossGroupDedup:    true,
				CrossGroupDedupGap: 30 * time.Second,
			},
			wantErr: true,
		},
		{
			name: "gap with fill_gaps",
			cfg: ProxeusConfig{
				CrossGroupDedup:         true,
				CrossGroupDedupFillGaps: true,
				CrossGroupDedupGap:      30 * time.Second,
			},
		},
		{
			name: "negative gap rejected",
			cfg: ProxeusConfig{
				CrossGroupDedup:         true,
				CrossGroupDedupFillGaps: true,
				CrossGroupDedupGap:      -time.Second,
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.Validate()
			if (err != nil) != tc.wantErr {
				t.Fatalf("Validate() = %v, wantErr %t", err, tc.wantErr)
			}
		})
	}
}

func TestConfigFromBytesRejectsUnknownKeys(t *testing.T) {
	const group = "proxeus:\n  server_groups:\n    - static_configs: [{targets: [a:9090]}]\n"
	for _, tc := range []struct {
		name string
		yaml string
		key  string
	}{
		{"proxeus level typo", "proxeus:\n  cross_group_dedup_ignore_label: [x]\n", "cross_group_dedup_ignore_label"},
		{"proxeus level typo dedupe", "proxeus:\n  cross_group_dedupe: true\n", "cross_group_dedupe"},
		{"wrong exact key", "proxeus:\n  cross_group_dedup: true\n  cross_group_exact_aggregates: true\n", "cross_group_exact_aggregates"},
		{"server group typo", group + "      inject_matcher: ['a=\"b\"']\n", "inject_matcher"},
		{"label filter typo", group + "      lable_filter: {}\n", "lable_filter"},
		{"label filter inner", group + "      label_filter: {dynamic_label: [job]}\n", "dynamic_label"},
		{"dialect typo", group + "      thanos: {dedupe: true}\n", "dedupe"},
		{"http client typo", group + "      http_client: {dial_timout: 1s}\n", "dial_timout"},
		{"auth typo", "proxeus:\n  auth:\n    basic:\n      users: {alice: $2y$10$UQbOpk92taKqc36tKQ/Cv.Cv/fKbm8FVspC6xGVg8GaGmSp.lYOcW}\n    exempt_path: [/x]\n", "exempt_path"},
		{"global typo", "global:\n  evaluation_intervall: 15s\n", "evaluation_intervall"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ConfigFromBytes([]byte(tc.yaml))
			if err == nil {
				t.Fatal("unknown key was accepted")
			}
			if !strings.Contains(err.Error(), tc.key) {
				t.Errorf("error does not name %q: %v", tc.key, err)
			}
		})
	}
}

func TestConfigFromBytesAcceptsEveryOption(t *testing.T) {
	const full = `
global:
  scrape_interval: 1m
  evaluation_interval: 15s
tls_server_config:
  cert_file: server.crt
  key_file: server.key
proxeus:
  cross_group_dedup: true
  cross_group_exact: true
  cross_group_dedup_metadata: true
  cross_group_partial_response: true
  cross_group_dedup_ignore_labels: [receive_replica, tenant_id]
  cross_group_dedup_fill_gaps: true
  cross_group_dedup_gap: 30s
  cross_group_overlap_probe:
    interval: 1m
    selector: up
    by: [job, instance]
  auth:
    exempt_paths: [/-/healthy]
    basic:
      users:
        alice: $2y$10$UQbOpk92taKqc36tKQ/Cv.Cv/fKbm8FVspC6xGVg8GaGmSp.lYOcW
    oidc:
      issuer_url: http://dex.example/dex
      client_id: proxeus
      username_claim: email
      groups_claim: groups
      skip_issuer_verification: false
    trusted_header:
      user_header: X-Forwarded-User
      groups_header: X-Forwarded-Groups
      trusted_proxies: [10.0.0.0/8]
    authorization:
      allowed_users: [alice]
      allowed_groups: [authors]
      routes:
        - path_prefix: /mcp
          allowed_users: [alice]
          allowed_groups: [authors]
  server_groups:
    - name: thanos
      backend_type: thanos
      static_configs:
        - targets: [thanos:9090]
      labels: {backend: thanos}
      remote_read: true
      remote_read_path: /api/v1/read
      scheme: http
      path_prefix: /thanos
      query_params: {a: b}
      http_headers: {X-Scope: tenant}
      http_client:
        dial_timeout: 5s
        follow_redirects: true
      relabel_configs:
        - target_label: x
          replacement: y
      metrics_relabel_configs:
        - source_label: a
          target_label: b
          action: replace
      thanos:
        dedup: true
        partial_response: false
        max_source_resolution: 5m
        replica_labels: [replica]
      native_histogram:
        metadata_refresh: 5m
        allow_lossy: true
      anti_affinity: 10s
      anti_affinity_dynamic: true
      timeout: 1m
      max_idle_conns: 10
      max_idle_conns_per_host: 5
      idle_conn_timeout: 30s
      ignore_error: true
      downgrade_error: false
      relative_time_range:
        start: -24h
        end: 0s
        truncate: true
      label_filter:
        dynamic_labels: [job]
        sync_interval: 5m
        static_labels_include: {instance: [i1]}
        static_labels_exclude: {__name__: [up]}
      inject_matchers: ['cluster="A"']
      prefer_max: true
      align_query_range_with_step: true
    - name: vm
      backend_type: victoriametrics
      static_configs:
        - targets: [vm:8428]
      labels: {backend: vm}
      absolute_time_range:
        start: 2024-01-01T00:00:00Z
        end: 2025-01-01T00:00:00Z
      victoriametrics:
        nocache: true
        extra_filters: ['{job="a"}']
        max_lookback: 5m
        deny_partial_response: true
    - name: mimir
      backend_type: mimir
      static_configs:
        - targets: [mimir:8080]
      labels: {backend: mimir}
      mimir:
        tenant: t1
`
	if _, err := ConfigFromBytes([]byte(full)); err != nil {
		t.Fatalf("config exercising every option was rejected: %v", err)
	}
}
