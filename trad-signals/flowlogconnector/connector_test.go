package flowlogconnector

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap/zaptest"
)

func newTestLogs(bodies ...string) plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	sl := rl.ScopeLogs().AppendEmpty()
	for _, b := range bodies {
		lr := sl.LogRecords().AppendEmpty()
		lr.Body().SetStr(b)
	}
	return ld
}

func newTestConnector(t *testing.T, sink *consumertest.TracesSink) *flowLogConnector {
	t.Helper()
	c, err := newConnector(zaptest.NewLogger(t), &Config{}, sink)
	require.NoError(t, err)
	return c
}

func newStartedTestConnector(t *testing.T, sink *consumertest.TracesSink) *flowLogConnector {
	t.Helper()
	c := newTestConnector(t, sink)
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, c.Start(ctx, nil))
	t.Cleanup(func() {
		cancel()
		require.NoError(t, c.Shutdown(context.Background()))
	})
	return c
}

func requireConsumedTraces(t *testing.T, sink *consumertest.TracesSink, want int) []ptrace.Traces {
	t.Helper()

	var traces []ptrace.Traces
	require.Eventually(t, func() bool {
		traces = sink.AllTraces()
		return len(traces) == want
	}, time.Second, 10*time.Millisecond)

	return traces
}

func TestNewConnector(t *testing.T) {
	sink := &consumertest.TracesSink{}
	logger := zaptest.NewLogger(t)

	c, err := newConnector(logger, &Config{}, sink)

	require.NoError(t, err)
	assert.NotNil(t, c)
	assert.Equal(t, logger, c.logger)
	assert.NotNil(t, c.nextConsumer)
}

func TestCapabilities(t *testing.T) {
	sink := &consumertest.TracesSink{}
	c := newTestConnector(t, sink)
	assert.False(t, c.Capabilities().MutatesData)
}

func TestStartShutdown(t *testing.T) {
	sink := &consumertest.TracesSink{}
	c := newTestConnector(t, sink)
	ctx := context.Background()

	assert.NoError(t, c.Start(ctx, nil))
	assert.NoError(t, c.Shutdown(ctx))
}

func TestConsumeLogs(t *testing.T) {
	const header = "version srcaddr dstaddr srcport dstport protocol start end action"

	tests := []struct {
		name          string
		bodies        []string
		wantSpanCount int
	}{
		{
			name:          "empty log body produces no spans",
			bodies:        []string{""},
			wantSpanCount: 0,
		},
		{
			name:          "header only produces no spans",
			bodies:        []string{header},
			wantSpanCount: 0,
		},
		{
			name: "single valid flow log",
			bodies: []string{
				header + "\n2 10.0.0.1 10.0.0.2 443 49152 6 1620000000 1620000060 ACCEPT",
			},
			wantSpanCount: 1,
		},
		{
			name: "multiple data lines in one body",
			bodies: []string{
				header + "\n" +
					"2 10.0.0.1 10.0.0.2 443 49152 6 1620000000 1620000060 ACCEPT\n" +
					"2 10.0.0.3 10.0.0.4 80 49153 17 1620000100 1620000160 REJECT",
			},
			wantSpanCount: 2,
		},
		{
			name:          "data without prior header is skipped",
			bodies:        []string{"2 10.0.0.1 10.0.0.2 443 49152 6 1620000000 1620000060 ACCEPT"},
			wantSpanCount: 0,
		},
		{
			name: "field count mismatch is skipped",
			bodies: []string{
				header + "\n2 10.0.0.1 10.0.0.2",
			},
			wantSpanCount: 0,
		},
		{
			name: "blank lines are ignored",
			bodies: []string{
				header + "\n\n2 10.0.0.1 10.0.0.2 443 49152 6 1620000000 1620000060 ACCEPT\n\n",
			},
			wantSpanCount: 1,
		},
		{
			name: "whitespace-only lines are ignored",
			bodies: []string{
				header + "\n   \n2 10.0.0.1 10.0.0.2 443 49152 6 1620000000 1620000060 ACCEPT",
			},
			wantSpanCount: 1,
		},
		{
			name: "multiple log records in single batch",
			bodies: []string{
				header + "\n2 10.0.0.1 10.0.0.2 443 49152 6 1620000000 1620000060 ACCEPT",
				header + "\n2 10.0.0.3 10.0.0.4 80 49153 17 1620000100 1620000160 REJECT",
			},
			wantSpanCount: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &consumertest.TracesSink{}
			c := newStartedTestConnector(t, sink)

			ld := newTestLogs(tt.bodies...)
			err := c.ConsumeLogs(context.Background(), ld)
			require.NoError(t, err)

			allTraces := requireConsumedTraces(t, sink, 1)
			require.Len(t, allTraces, 1)

			totalSpans := 0
			for _, td := range allTraces {
				totalSpans += td.SpanCount()
			}
			assert.Equal(t, tt.wantSpanCount, totalSpans)
		})
	}
}

func TestBuildSpanAttributes(t *testing.T) {
	tests := []struct {
		name         string
		header       string
		dataLine     string
		wantSpanName string
		wantStartTs  pcommon.Timestamp
		wantEndTs    pcommon.Timestamp
		wantStrAttrs map[string]string
		wantIntAttrs map[string]int64
	}{
		{
			name:         "tcp flow with all core fields",
			header:       "version srcaddr dstaddr srcport dstport protocol start end action",
			dataLine:     "2 10.0.0.1 10.0.0.2 443 49152 6 1620000000 1620000060 ACCEPT",
			wantSpanName: "flow_ipv4_tcp",
			wantStartTs:  pcommon.Timestamp(1620000000 * 1_000_000_000),
			wantEndTs:    pcommon.Timestamp(1620000060 * 1_000_000_000),
			wantStrAttrs: map[string]string{
				"source.address":              "10.0.0.1",
				"destination.address":         "10.0.0.2",
				"network.transport":           "tcp",
				"flow.forwarding.status.name": "ACCEPT",
			},
			wantIntAttrs: map[string]int64{
				"source.port":         443,
				"destination.port":    49152,
				"flow.export.version": 2,
			},
		},
		{
			name:         "udp protocol mapped correctly",
			header:       "version srcaddr dstaddr srcport dstport protocol start end",
			dataLine:     "2 10.0.0.1 10.0.0.2 53 49152 17 1620000000 1620000060",
			wantSpanName: "flow_ipv4_udp",
			wantStartTs:  pcommon.Timestamp(1620000000 * 1_000_000_000),
			wantEndTs:    pcommon.Timestamp(1620000060 * 1_000_000_000),
			wantStrAttrs: map[string]string{
				"source.address":      "10.0.0.1",
				"destination.address": "10.0.0.2",
				"network.transport":   "udp",
			},
			wantIntAttrs: map[string]int64{
				"source.port":         53,
				"destination.port":    49152,
				"flow.export.version": 2,
			},
		},
		{
			name:         "ipv6 icmpv6 span name",
			header:       "version srcaddr dstaddr type protocol start end",
			dataLine:     "2 ::1 ::2 IPv6 58 1620000000 1620000060",
			wantSpanName: "flow_ipv6_icmpv6",
			wantStartTs:  pcommon.Timestamp(1620000000 * 1_000_000_000),
			wantEndTs:    pcommon.Timestamp(1620000060 * 1_000_000_000),
			wantStrAttrs: map[string]string{
				"source.address":        "::1",
				"destination.address":   "::2",
				"aws.traffic_type.name": "IPv6",
				"network.transport":     "icmpv6",
			},
			wantIntAttrs: map[string]int64{
				"flow.export.version": 2,
			},
		},
		{
			name:         "dash values excluded from attributes",
			header:       "version srcaddr dstaddr srcport dstport protocol start end",
			dataLine:     "2 10.0.0.1 - 443 - 6 1620000000 1620000060",
			wantSpanName: "flow_ipv4_tcp",
			wantStartTs:  pcommon.Timestamp(1620000000 * 1_000_000_000),
			wantEndTs:    pcommon.Timestamp(1620000060 * 1_000_000_000),
			wantStrAttrs: map[string]string{
				"source.address":    "10.0.0.1",
				"network.transport": "tcp",
			},
			wantIntAttrs: map[string]int64{
				"source.port":         443,
				"flow.export.version": 2,
			},
		},
		{
			name:         "unknown fields get aws.vpc.flowlog prefix",
			header:       "version srcaddr custom-field",
			dataLine:     "2 10.0.0.1 myvalue",
			wantSpanName: "flow_ipv4_unknown",
			wantStrAttrs: map[string]string{
				"source.address":               "10.0.0.1",
				"aws.vpc.flowlog.custom-field": "myvalue",
			},
			wantIntAttrs: map[string]int64{
				"flow.export.version": 2,
			},
		},
		{
			name:         "unmapped protocol number kept as string",
			header:       "version srcaddr protocol start end",
			dataLine:     "2 10.0.0.1 99 1620000000 1620000060",
			wantSpanName: "flow_ipv4_unknown",
			wantStartTs:  pcommon.Timestamp(1620000000 * 1_000_000_000),
			wantEndTs:    pcommon.Timestamp(1620000060 * 1_000_000_000),
			wantStrAttrs: map[string]string{
				"source.address":    "10.0.0.1",
				"network.transport": "99",
			},
			wantIntAttrs: map[string]int64{
				"flow.export.version": 2,
			},
		},
		{
			name:         "aws enrichment fields mapped",
			header:       "version srcaddr vpc-id subnet-id instance-id region az-id interface-id",
			dataLine:     "2 10.0.0.1 vpc-abc subnet-xyz i-12345 us-east-1 use1-az1 eni-98765",
			wantSpanName: "flow_ipv4_unknown",
			wantStrAttrs: map[string]string{
				"source.address":         "10.0.0.1",
				"aws.vpc.id":             "vpc-abc",
				"aws.subnet.id":          "subnet-xyz",
				"aws.instance.id":        "i-12345",
				"aws.region":             "us-east-1",
				"aws.az.id":              "use1-az1",
				"network.interface.name": "eni-98765",
			},
			wantIntAttrs: map[string]int64{
				"flow.export.version": 2,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &consumertest.TracesSink{}
			c := newStartedTestConnector(t, sink)

			body := tt.header + "\n" + tt.dataLine
			ld := newTestLogs(body)

			err := c.ConsumeLogs(context.Background(), ld)
			require.NoError(t, err)

			allTraces := requireConsumedTraces(t, sink, 1)
			require.Len(t, allTraces, 1)

			td := allTraces[0]
			require.Equal(t, 1, td.SpanCount())

			rs := td.ResourceSpans().At(0)
			svcName, ok := rs.Resource().Attributes().Get("service.name")
			require.True(t, ok)
			assert.Equal(t, "netobserv", svcName.Str())

			ss := rs.ScopeSpans().At(0)
			assert.Equal(t, "flowlog.connector", ss.Scope().Name())

			span := ss.Spans().At(0)
			assert.Equal(t, tt.wantSpanName, span.Name())
			assert.Equal(t, ptrace.SpanKindClient, span.Kind())
			assert.False(t, span.TraceID().IsEmpty())
			assert.False(t, span.SpanID().IsEmpty())

			if tt.wantStartTs > 0 {
				assert.Equal(t, tt.wantStartTs, span.StartTimestamp())
			}
			if tt.wantEndTs > 0 {
				assert.Equal(t, tt.wantEndTs, span.EndTimestamp())
			}

			attrs := span.Attributes()
			for key, want := range tt.wantStrAttrs {
				got, exists := attrs.Get(key)
				if assert.Truef(t, exists, "missing string attr %q", key) {
					assert.Equalf(t, want, got.Str(), "attr %q", key)
				}
			}
			for key, want := range tt.wantIntAttrs {
				got, exists := attrs.Get(key)
				if assert.Truef(t, exists, "missing int attr %q", key) {
					assert.Equalf(t, want, got.Int(), "attr %q", key)
				}
			}
		})
	}
}

func TestSpanName(t *testing.T) {
	tests := []struct {
		name   string
		record map[string]string
		want   string
	}{
		{
			name:   "tcp ipv4",
			record: map[string]string{"protocol": "6"},
			want:   "flow_ipv4_tcp",
		},
		{
			name:   "udp ipv4",
			record: map[string]string{"protocol": "17"},
			want:   "flow_ipv4_udp",
		},
		{
			name:   "icmp ipv4",
			record: map[string]string{"protocol": "1"},
			want:   "flow_ipv4_icmp",
		},
		{
			name:   "gre ipv4",
			record: map[string]string{"protocol": "47"},
			want:   "flow_ipv4_gre",
		},
		{
			name:   "esp ipv4",
			record: map[string]string{"protocol": "50"},
			want:   "flow_ipv4_esp",
		},
		{
			name:   "sctp ipv4",
			record: map[string]string{"protocol": "132"},
			want:   "flow_ipv4_sctp",
		},
		{
			name:   "tcp ipv6",
			record: map[string]string{"protocol": "6", "type": "IPv6"},
			want:   "flow_ipv6_tcp",
		},
		{
			name:   "no protocol defaults to unknown",
			record: map[string]string{},
			want:   "flow_ipv4_unknown",
		},
		{
			name:   "unmapped protocol number defaults to unknown",
			record: map[string]string{"protocol": "99"},
			want:   "flow_ipv4_unknown",
		},
		{
			name:   "ipv6 type is case insensitive",
			record: map[string]string{"protocol": "6", "type": "ipv6"},
			want:   "flow_ipv6_tcp",
		},
		{
			name:   "non-ipv6 type stays ipv4",
			record: map[string]string{"protocol": "6", "type": "IPv4"},
			want:   "flow_ipv4_tcp",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, spanName(tt.record))
		})
	}
}

func TestGenerateTraceID(t *testing.T) {
	tests := []struct {
		name   string
		record map[string]string
	}{
		{
			name: "full five-tuple",
			record: map[string]string{
				"srcaddr": "10.0.0.1", "dstaddr": "10.0.0.2",
				"srcport": "443", "dstport": "49152", "protocol": "6",
			},
		},
		{
			name:   "empty record",
			record: map[string]string{},
		},
		{
			name:   "partial fields",
			record: map[string]string{"srcaddr": "10.0.0.1"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name+" is non-empty", func(t *testing.T) {
			assert.False(t, generateTraceID(tt.record).IsEmpty())
		})
	}

	t.Run("deterministic for identical inputs", func(t *testing.T) {
		rec := map[string]string{
			"srcaddr": "10.0.0.1", "dstaddr": "10.0.0.2",
			"srcport": "443", "dstport": "49152", "protocol": "6",
		}
		assert.Equal(t, generateTraceID(rec), generateTraceID(rec))
	})

	t.Run("different inputs produce different IDs", func(t *testing.T) {
		a := map[string]string{
			"srcaddr": "10.0.0.1", "dstaddr": "10.0.0.2",
			"srcport": "443", "dstport": "49152", "protocol": "6",
		}
		b := map[string]string{
			"srcaddr": "10.0.0.3", "dstaddr": "10.0.0.4",
			"srcport": "80", "dstport": "49153", "protocol": "17",
		}
		assert.NotEqual(t, generateTraceID(a), generateTraceID(b))
	})
}

func TestGenerateSpanID(t *testing.T) {
	tests := []struct {
		name   string
		record map[string]string
	}{
		{
			name: "with start end and srcaddr",
			record: map[string]string{
				"start": "1620000000", "end": "1620000060", "srcaddr": "10.0.0.1",
			},
		},
		{
			name:   "empty record",
			record: map[string]string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name+" is non-empty", func(t *testing.T) {
			assert.False(t, generateSpanID(tt.record).IsEmpty())
		})
	}

	t.Run("deterministic for identical inputs", func(t *testing.T) {
		rec := map[string]string{
			"start": "1620000000", "end": "1620000060", "srcaddr": "10.0.0.1",
		}
		assert.Equal(t, generateSpanID(rec), generateSpanID(rec))
	})

	t.Run("different inputs produce different IDs", func(t *testing.T) {
		a := map[string]string{
			"start": "1620000000", "end": "1620000060", "srcaddr": "10.0.0.1",
		}
		b := map[string]string{
			"start": "1620000100", "end": "1620000160", "srcaddr": "10.0.0.2",
		}
		assert.NotEqual(t, generateSpanID(a), generateSpanID(b))
	})
}
