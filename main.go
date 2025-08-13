package main

import (
	"context"
	"github.com/dan-dawson/prometheus-auto-metrics/pkg/metrics"
)

func main() {
	ctx := context.Background()
	c := metrics.NewCollector()

	go c.StartMetricCollector(ctx)
	metric := c.NewMetric()
	metric.Success()
	<-ctx.Done()
}
