// assets_test.go checks that the dashboard and alert rules name only metrics
// this process can publish, plus the read-renewal series scraped from the API.
// Loader panels pin the ServiceMonitor job and either keep instance=~"$instance"
// (process panels) or aggregate instance away for the singleton workload.
// API renewal panels keep their own job and instance variables.

package observability_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"beehive-hot-to-cold-loader/internal/control"
	"beehive-hot-to-cold-loader/internal/observability"
	"github.com/prometheus/common/expfmt"
	"go.yaml.in/yaml/v3"
)

func TestDashboardAndRuleMetricsExist(t *testing.T) {
	store, err := control.Open(filepath.Join(t.TempDir(), "journal.db"), "waggle", "lakehouse", "2025-03-01")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	metrics := observability.New(720*time.Hour, true, false)
	handler := metrics.Handler(func(ctx context.Context) (observability.Snapshot, error) {
		samples, err := store.MetricsSnapshot(ctx, control.SnapshotOptions{Retention: 720 * time.Hour, DeletionEnabled: true})
		if err != nil {
			return nil, err
		}
		// Include backup gauges even when Remote is unset (backup_configured=0).
		backups := &control.BackupService{Store: store}
		samples = append(samples, backups.Samples()...)
		return append(samples, observability.NewInventory().Samples()...), nil
	})
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
	if response.Code != 200 {
		t.Fatal(response.Code, response.Body.String())
	}
	parser := expfmt.TextParser{}
	families, err := parser.TextToMetricFamilies(strings.NewReader(response.Body.String()))
	if err != nil {
		t.Fatal(err)
	}
	known := map[string]bool{}
	// These external families belong to the separately scraped API, not this registry.
	for _, name := range []string{"hot_to_cold_read_renewals_total", "hot_to_cold_read_renewal_duration_seconds_sum", "hot_to_cold_read_renewal_duration_seconds_count"} {
		known[name] = true
	}
	for name, family := range families {
		known[name] = true
		if family.GetType().String() == "HISTOGRAM" {
			known[name+"_bucket"] = true
			known[name+"_sum"] = true
			known[name+"_count"] = true
		}
	}
	metricNames := regexp.MustCompile(`hot_to_cold_[a-z_]+`)
	base := filepath.Join("..", "..", "observability")
	read := func(name string) []byte {
		contents, err := os.ReadFile(filepath.Join(base, name))
		if err != nil {
			t.Fatal(err)
		}
		return contents
	}
	check := func(expr string) {
		for _, name := range metricNames.FindAllString(expr, -1) {
			if !known[name] {
				t.Error("artifact refers to missing metric", name)
			}
		}
	}
	type dashPanel struct {
		ID      int         `json:"id"`
		Type    string      `json:"type"`
		Targets []struct {
			Expr string `json:"expr"`
		} `json:"targets"`
		Panels []dashPanel `json:"panels"`
	}
	var dashboard struct {
		UID    string      `json:"uid"`
		Schema int         `json:"schemaVersion"`
		Panels []dashPanel `json:"panels"`
	}
	if err = json.Unmarshal(read("grafana/beehive-hot-to-cold-loader.json"), &dashboard); err != nil {
		t.Fatal(err)
	}
	if dashboard.UID != "beehive-hot-to-cold-loader" || dashboard.Schema != 42 {
		t.Fatal("unstable dashboard identity/schema")
	}
	ids := map[int]bool{}
	var visit func([]dashPanel)
	visit = func(panels []dashPanel) {
		for _, panel := range panels {
			if ids[panel.ID] {
				t.Fatal("duplicate panel ID")
			}
			ids[panel.ID] = true
			if len(panel.Panels) > 0 {
				visit(panel.Panels)
			}
			if panel.Type == "row" || panel.Type == "text" {
				continue
			}
			if len(panel.Targets) == 0 {
				t.Fatal("panel missing query")
			}
			for _, target := range panel.Targets {
				check(target.Expr)
				// Node-graph edges are static vector(1) labels, not scraped series.
				if strings.Contains(target.Expr, "vector(1)") && !metricNames.MatchString(target.Expr) {
					continue
				}
				if strings.Contains(target.Expr, "$api_job") {
					if !strings.Contains(target.Expr, `job=~"$api_job"`) || !strings.Contains(target.Expr, `instance=~"$api_instance"`) {
						t.Error("query not scoped to selected targets", target.Expr)
					}
					continue
				}
				// Companion Influx scrape availability for the service availability timeline.
				if strings.Contains(target.Expr, `up{job="beehive-influxdb"}`) {
					if !(strings.Contains(target.Expr, "without(instance)") || strings.Contains(target.Expr, "without (instance)") ||
						strings.Contains(target.Expr, " by(") || strings.Contains(target.Expr, " by (")) {
						t.Error("influx availability query must drop instance labels", target.Expr)
					}
					continue
				}
				if !strings.Contains(target.Expr, `job="beehive-hot-to-cold-loader"`) {
					t.Error("query not scoped to selected targets", target.Expr)
					continue
				}
				hasInstance := strings.Contains(target.Expr, `instance=~"$instance"`)
				dropsInstance := strings.Contains(target.Expr, "without(instance)") ||
					strings.Contains(target.Expr, "without (instance)") ||
					strings.Contains(target.Expr, " by(") ||
					strings.Contains(target.Expr, " by (")
				if !hasInstance && !dropsInstance {
					t.Error("query not scoped to selected targets", target.Expr)
				}
			}
		}
	}
	visit(dashboard.Panels)
	var rules struct {
		Groups []struct {
			Rules []struct{ Alert, Expr, For string } `yaml:"rules"`
		} `yaml:"groups"`
	}
	if err = yaml.Unmarshal(read("prometheus/alerts.yaml"), &rules); err != nil {
		t.Fatal(err)
	}
	for _, group := range rules.Groups {
		for _, rule := range group.Rules {
			if rule.Alert == "" || rule.Expr == "" {
				t.Fatal("empty alert")
			}
			check(rule.Expr)
			if _, err = time.ParseDuration(rule.For); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, name := range []string{"prometheus/scrape.yaml", "prometheus/alerts.test.yaml"} {
		var doc map[string]any
		if err = yaml.Unmarshal(read(name), &doc); err != nil {
			t.Fatal(name, err)
		}
	}
}
