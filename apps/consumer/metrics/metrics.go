package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Metrics struct {
	registry *prometheus.Registry

	eventsReceived  *prometheus.CounterVec
	eventsProcessed *prometheus.CounterVec
	eventsFailed    *prometheus.CounterVec
	eventsRetried   *prometheus.CounterVec
	eventsDeferred  *prometheus.CounterVec
	eventsAcked     *prometheus.CounterVec

	processingDuration *prometheus.HistogramVec
	activeWorkers      *prometheus.GaugeVec
}

func New() *Metrics {
	registry := prometheus.NewRegistry()

	m := &Metrics{
		registry: registry,

		eventsReceived: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "fluxion_events_received_total",
				Help: "Total number of messages received from transports.",
			},
			[]string{"transport"},
		),

		eventsProcessed: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "fluxion_events_processed_total",
				Help: "Total number of events successfully processed.",
			},
			[]string{"transport"},
		),

		eventsFailed: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "fluxion_events_failed_total",
				Help: "Total number of event processing failures.",
			},
			[]string{"transport", "failure_kind"},
		),

		eventsRetried: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "fluxion_events_retried_total",
				Help: "Total number of messages scheduled for retry.",
			},
			[]string{"transport", "failure_kind"},
		),

		eventsDeferred: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "fluxion_events_deferred_total",
				Help: "Total number of messages deferred because another worker owns the claim.",
			},
			[]string{"transport"},
		),

		eventsAcked: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: "fluxion_events_acked_total",
				Help: "Total number of messages successfully acknowledged by the transport.",
			},
			[]string{"transport"},
		),

		processingDuration: prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "fluxion_event_processing_duration_seconds",
				Help:    "Time spent processing events.",
				Buckets: prometheus.DefBuckets,
			},
			[]string{"transport"},
		),

		activeWorkers: prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "fluxion_workers_active",
				Help: "Number of workers currently processing events.",
			},
			[]string{"transport"},
		),
	}

	registry.MustRegister(
		m.eventsReceived,
		m.eventsProcessed,
		m.eventsFailed,
		m.eventsRetried,
		m.eventsDeferred,
		m.eventsAcked,
		m.processingDuration,
		m.activeWorkers,
	)

	return m
}

func (m *Metrics) RecordReceived(transport string) {
	m.eventsReceived.WithLabelValues(transport).Inc()
}

func (m *Metrics) RecordProcessed(transport string) {
	m.eventsProcessed.WithLabelValues(transport).Inc()
}

func (m *Metrics) RecordFailed(transport, failureKind string) {
	m.eventsFailed.WithLabelValues(transport, failureKind).Inc()
}

func (m *Metrics) RecordRetried(transport, failureKind string) {
	m.eventsRetried.WithLabelValues(transport, failureKind).Inc()
}

func (m *Metrics) RecordDeferred(transport string) {
	m.eventsDeferred.WithLabelValues(transport).Inc()
}

func (m *Metrics) RecordAcked(transport string) {
	m.eventsAcked.WithLabelValues(transport).Inc()
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(
		m.registry,
		promhttp.HandlerOpts{},
	)
}

func (m *Metrics) RecordProcessingDuration(transport string, duration time.Duration) {
	m.processingDuration.WithLabelValues(transport).Observe(duration.Seconds())
}

func (m *Metrics) IncActiveWorkers(transport string) {
	m.activeWorkers.WithLabelValues(transport).Inc()
}

func (m *Metrics) DecActiveWorkers(transport string) {
	m.activeWorkers.WithLabelValues(transport).Dec()
}
