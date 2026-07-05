// Command sendmetrics is a smoke-test client for a running otlp-metric-store
// instance. It simulates a few scrape cycles from multiple services, with a
// variety of metric types, attribute types and values:
//
//   - per service: cpu.utilization gauges (one series per core),
//     a memory.usage gauge, http.requests.total cumulative monotonic sums
//     (one series per method/status pair) and a queue.depth.changes delta
//     non-monotonic sum
//   - string, int and bool attribute values
//   - float and int data point values
package main

import (
	"context"
	"flag"
	"log"
	"math/rand"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	addr     = flag.String("addr", "localhost:4317", "otlp-metric-store gRPC address")
	points   = flag.Int("points", 5, "data points per series (one per simulated scrape)")
	interval = flag.Duration("interval", 15*time.Second, "simulated scrape interval between points")
)

func strAttr(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}}}
}

func intAttr(key string, value int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: value}}}
}

func boolAttr(key string, value bool) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: value}}}
}

func doublePoint(attrs []*commonpb.KeyValue, timeNano uint64, value float64) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:   attrs,
		TimeUnixNano: timeNano,
		Value:        &metricspb.NumberDataPoint_AsDouble{AsDouble: value},
	}
}

func intPoint(attrs []*commonpb.KeyValue, startNano, timeNano uint64, value int64) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: startNano,
		TimeUnixNano:      timeNano,
		Value:             &metricspb.NumberDataPoint_AsInt{AsInt: value},
	}
}

type service struct {
	name   string
	env    string
	region string
	host   string
	canary bool
}

var services = []service{
	{name: "checkout", env: "production", region: "eu-west-1", host: "checkout-7d9f", canary: false},
	{name: "payments", env: "staging", region: "us-east-1", host: "payments-1a2b", canary: true},
}

func main() {
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("connecting to %s: %v", *addr, err)
	}
	defer conn.Close()

	client := colmetricspb.NewMetricsServiceClient(conn)

	now := time.Now()
	start := now.Add(-time.Duration(*points) * *interval)
	startNano := uint64(start.UnixNano())

	// scrapeTime returns the timestamp of the i-th simulated scrape, the
	// last one landing at "now".
	scrapeTime := func(i int) uint64 {
		return uint64(now.Add(-time.Duration(*points-1-i) * *interval).UnixNano())
	}
	deltaStartTime := func(i int) uint64 {
		if i == 0 {
			return startNano
		}
		return scrapeTime(i - 1)
	}

	var resourceMetrics []*metricspb.ResourceMetrics
	totalPoints := 0

	for _, svc := range services {
		var metrics []*metricspb.Metric

		// Gauge: cpu.utilization, one series per core (int attribute).
		var cpuPoints []*metricspb.NumberDataPoint
		for core := int64(0); core < 2; core++ {
			for i := 0; i < *points; i++ {
				cpuPoints = append(cpuPoints, doublePoint(
					[]*commonpb.KeyValue{intAttr("cpu", core), strAttr("state", "user")},
					scrapeTime(i), 20+80*rand.Float64()))
				totalPoints++
			}
		}
		metrics = append(metrics, &metricspb.Metric{
			Name:        "system.cpu.utilization",
			Description: "CPU utilization per core",
			Unit:        "%",
			Data:        &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: cpuPoints}},
		})

		// Gauge: memory.usage with int values, no datapoint attributes.
		var memPoints []*metricspb.NumberDataPoint
		for i := 0; i < *points; i++ {
			memPoints = append(memPoints, intPoint(nil, 0, scrapeTime(i), 512_000_000+rand.Int63n(256_000_000)))
			totalPoints++
		}
		metrics = append(metrics, &metricspb.Metric{
			Name:        "system.memory.usage",
			Description: "Memory in use",
			Unit:        "By",
			Data:        &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: memPoints}},
		})

		// Sum: http.requests.total, cumulative monotonic, one series per
		// method/status pair, counters increasing across scrapes.
		var reqPoints []*metricspb.NumberDataPoint
		for _, method := range []string{"GET", "POST"} {
			for _, status := range []int64{200, 500} {
				counter := rand.Int63n(1000)
				for i := 0; i < *points; i++ {
					counter += rand.Int63n(50)
					reqPoints = append(reqPoints, intPoint(
						[]*commonpb.KeyValue{strAttr("http.method", method), intAttr("http.status_code", status)},
						startNano, scrapeTime(i), counter))
					totalPoints++
				}
			}
		}
		metrics = append(metrics, &metricspb.Metric{
			Name:        "http.requests.total",
			Description: "Total HTTP requests",
			Unit:        "{request}",
			Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
				IsMonotonic:            true,
				DataPoints:             reqPoints,
			}},
		})

		// Sum: queue.depth, delta and non-monotonic (an up-down counter).
		var queuePoints []*metricspb.NumberDataPoint
		for i := 0; i < *points; i++ {
			queuePoints = append(queuePoints, intPoint(
				[]*commonpb.KeyValue{strAttr("queue", "orders")},
				deltaStartTime(i), scrapeTime(i), rand.Int63n(41)-20))
			totalPoints++
		}
		metrics = append(metrics, &metricspb.Metric{
			Name:        "queue.depth.changes",
			Description: "Queue depth changes per scrape",
			Unit:        "{item}",
			Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
				AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA,
				IsMonotonic:            false,
				DataPoints:             queuePoints,
			}},
		})

		resourceMetrics = append(resourceMetrics, &metricspb.ResourceMetrics{
			Resource: &resourcepb.Resource{
				Attributes: []*commonpb.KeyValue{
					strAttr("service.name", svc.name),
					strAttr("deployment.environment", svc.env),
					strAttr("cloud.region", svc.region),
					strAttr("host.name", svc.host),
					boolAttr("canary", svc.canary),
				},
			},
			ScopeMetrics: []*metricspb.ScopeMetrics{
				{
					Scope:   &commonpb.InstrumentationScope{Name: "smoke-scope", Version: "0.1.0"},
					Metrics: metrics,
				},
			},
		})
	}

	resp, err := client.Export(ctx, &colmetricspb.ExportMetricsServiceRequest{ResourceMetrics: resourceMetrics})
	if err != nil {
		log.Fatalf("export failed: %v", err)
	}

	// 2 cpu series + 1 memory + 4 http + 1 queue = 8 series per service.
	seriesPerService := 8
	log.Printf("export succeeded: %d services, %d series, %d data points (rejected=%d)",
		len(services), len(services)*seriesPerService, totalPoints,
		resp.GetPartialSuccess().GetRejectedDataPoints())
}
