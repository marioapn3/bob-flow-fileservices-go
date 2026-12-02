package file

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type operationalMetrics struct {
	repository Store
	desc       *prometheus.Desc
}

func OperationalMetrics(r Store) prometheus.Collector {
	return operationalMetrics{r, prometheus.NewDesc("blob_flow_oldest_due_seconds",
		"Age in seconds of the oldest due record per work category.", []string{"queue"}, nil)}
}

func (m operationalMetrics) Describe(ch chan<- *prometheus.Desc) { ch <- m.desc }

func (m operationalMetrics) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ages, err := m.repository.DueAges(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(m.desc, err)
		return
	}
	for category, seconds := range ages {
		ch <- prometheus.MustNewConstMetric(m.desc, prometheus.GaugeValue, seconds, category)
	}
}
