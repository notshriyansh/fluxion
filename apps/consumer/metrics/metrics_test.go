package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsHandlerExposesRecordedMetrics(t *testing.T) {
	m := New()

	m.RecordReceived("cloudflare")
	m.RecordReceived("cloudflare")
	m.RecordProcessed("cloudflare")
	m.RecordProcessingDuration("cloudflare", 250*time.Millisecond)
	m.RecordFailed("cloudflare", "retryable")
	m.RecordRetried("cloudflare", "retryable")
	m.RecordDeferred("cloudflare")
	m.RecordAcked("cloudflare")
	for range 3 {
		m.IncActiveWorkers("cloudflare")
	}

	req := httptest.NewRequest("GET", "/metrics", nil)
	recorder := httptest.NewRecorder()

	m.Handler().ServeHTTP(recorder, req)

	if recorder.Code != 200 {
		t.Fatalf("expected status 200, got %d", recorder.Code)
	}

	body := recorder.Body.String()

	expected := []string{
		`fluxion_events_received_total{transport="cloudflare"} 2`,
		`fluxion_events_processed_total{transport="cloudflare"} 1`,
		`fluxion_events_failed_total{failure_kind="retryable",transport="cloudflare"} 1`,
		`fluxion_events_retried_total{failure_kind="retryable",transport="cloudflare"} 1`,
		`fluxion_events_deferred_total{transport="cloudflare"} 1`,
		`fluxion_events_acked_total{transport="cloudflare"} 1`,
		`fluxion_workers_active{transport="cloudflare"} 3`,
		`fluxion_event_processing_duration_seconds_count{transport="cloudflare"} 1`,
	}

	for _, metric := range expected {
		if !strings.Contains(body, metric) {
			t.Errorf("expected metrics output to contain %q", metric)
		}
	}
}

func TestNewCreatesIndependentRegistries(t *testing.T) {
	first := New()
	second := New()

	first.RecordReceived("cloudflare")

	req := httptest.NewRequest("GET", "/metrics", nil)
	recorder := httptest.NewRecorder()

	second.Handler().ServeHTTP(recorder, req)

	if strings.Contains(recorder.Body.String(), "fluxion_events_received_total") {
		t.Fatal("second metrics registry should not contain first registry's measurements")
	}
}
