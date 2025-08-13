package metrics

import (
	"context"
	"fmt"
	"github.com/prometheus/client_golang/prometheus"
	"runtime"
	"strings"
	"time"
)

const (
	OperationNameLabel = "operation_name"
	ExitStatusLabel    = "exit_status"
)

var OperationTotalCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "operation_total_counter",
	Help: "counts number of times an operation has been called",
}, []string{OperationNameLabel})

var OperationFailedCounter = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "operation_failed_counter",
	Help: "counts number of times an operation has failed",
}, []string{OperationNameLabel})

var OperationLatencyHistogram = prometheus.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "operation_method_duration_seconds",
	Help:    "measure of the latency for operations",
	Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 25, 30},
}, []string{OperationNameLabel, ExitStatusLabel})

var MetricsToRegister = []prometheus.Collector{
	OperationTotalCounter,
	OperationFailedCounter,
	OperationLatencyHistogram,
}

func AddOperationFailureMetrics(operation string, timer time.Duration) {
	OperationLatencyHistogram.With(prometheus.Labels{
		OperationNameLabel: operation,
		ExitStatusLabel:    "failure",
	}).Observe(timer.Seconds())

	OperationTotalCounter.With(
		prometheus.Labels{
			OperationNameLabel: operation,
		},
	).Inc()

	OperationFailedCounter.With(prometheus.Labels{
		OperationNameLabel: operation,
	}).Inc()
}

func AddOperationSuccessMetrics(operation string, timer time.Duration) {
	OperationLatencyHistogram.With(prometheus.Labels{
		OperationNameLabel: operation,
		ExitStatusLabel:    "success",
	}).Observe(timer.Seconds())

	OperationTotalCounter.With(
		prometheus.Labels{
			OperationNameLabel: operation,
		},
	).Inc()
}

const (
	SUCCESS = iota
	FAILURE
)

type MetricStatus int

type Metric struct {
	OpName  string
	Timer   time.Time
	ReqChan chan CollectorRequest
}

func (c *Collector) NewMetric() Metric {
	metric := Metric{
		Timer:   time.Now(),
		ReqChan: c.ReqChan,
	}

	pc, _, _, ok := runtime.Caller(1)
	details := runtime.FuncForPC(pc)
	if ok && details != nil {
		nameSlice := strings.Split(details.Name(), ".")
		metric.OpName = nameSlice[len(nameSlice)-1]
	}

	return metric
}

func (w *Metric) Success() {
	w.ReqChan <- CollectorRequest{
		metric:  *w,
		endTime: time.Since(w.Timer),
		status:  SUCCESS,
	}
}

func (w *Metric) Failure(collector *Collector) {
	w.ReqChan <- CollectorRequest{
		metric:  *w,
		endTime: time.Since(w.Timer),
		status:  FAILURE,
	}
}

type CollectorRequest struct {
	metric  Metric
	endTime time.Duration
	status  MetricStatus
}

type Collector struct {
	ReqChan chan CollectorRequest
}

func NewCollector() Collector {
	return Collector{
		ReqChan: make(chan CollectorRequest),
	}
}

func (c *Collector) StartMetricCollector(ctx context.Context) {

	for {
		select {
		case <-ctx.Done():
			fmt.Println("Closing metrics collector..")
			close(c.ReqChan)
			return
		case req := <-c.ReqChan:
			switch req.status {
			case SUCCESS:
				fmt.Println("success hit")
				AddOperationSuccessMetrics(req.metric.OpName, req.endTime)
			case FAILURE:
				AddOperationFailureMetrics(req.metric.OpName, req.endTime)
			default:
				continue
			}
		}
	}
}
