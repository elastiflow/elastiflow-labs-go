package flowlogconnector

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"

	"github.com/elastiflow/pipelines"
	"github.com/elastiflow/pipelines/datastreams"
	"github.com/elastiflow/pipelines/datastreams/sources"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"
)

type flowLogConnector struct {
	logger       *zap.Logger
	config       *Config
	nextConsumer consumer.Traces
	receiver     chan plog.Logs
	errors       chan error
	pipeline     *pipelines.Pipeline[plog.Logs, ptrace.Traces]
}

func newConnector(
	logger *zap.Logger,
	cfg *Config,
	next consumer.Traces,
) (*flowLogConnector, error) {
	return &flowLogConnector{
		config: cfg,
		logger: logger,

		nextConsumer: next,
		receiver:     make(chan plog.Logs),
		errors:       make(chan error, 16),
	}, nil
}

func (c *flowLogConnector) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

func (c *flowLogConnector) Start(ctx context.Context, _ component.Host) error {
	c.pipeline = pipelines.New[plog.Logs, ptrace.Traces](ctx, sources.FromChannel(c.receiver), make(chan error))
	go func() {
		c.errors <- c.pipeline.Start(func(stream datastreams.DataStream[plog.Logs]) datastreams.DataStream[ptrace.Traces] {
			return streamSpansWithLogger(c.logger, stream)
		}).Sink(c)
	}()

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case err := <-c.errors:
				if err != nil {
					c.logger.Error("error in pipeline", zap.Error(err))
				}
			}
		}
	}()
	return nil
}

func (c *flowLogConnector) Shutdown(_ context.Context) error {
	if c.pipeline == nil {
		return nil
	}
	c.pipeline.Close()
	return nil
}

func (c *flowLogConnector) ConsumeLogs(ctx context.Context, ld plog.Logs) error {
	c.receiver <- ld
	return nil
}

func (c *flowLogConnector) Sink(ctx context.Context, ds datastreams.DataStream[ptrace.Traces]) error {
	for elem := range ds.Out() {
		c.errors <- c.nextConsumer.ConsumeTraces(ctx, elem)
	}
	return nil
}

func streamSpansWithLogger(
	logger *zap.Logger,
	stream datastreams.DataStream[plog.Logs],
) datastreams.DataStream[ptrace.Traces] {
	if logger == nil {
		logger = zap.NewNop()
	}

	return datastreams.Map(
		stream,
		func(ld plog.Logs) (ptrace.Traces, error) {
			traces := ptrace.NewTraces()
			var fields []string
			for i := 0; i < ld.ResourceLogs().Len(); i++ {
				rl := ld.ResourceLogs().At(i)
				for j := 0; j < rl.ScopeLogs().Len(); j++ {
					sl := rl.ScopeLogs().At(j)
					for k := 0; k < sl.LogRecords().Len(); k++ {
						lr := sl.LogRecords().At(k)
						body := lr.Body().Str()
						if body == "" {
							continue
						}

						for _, line := range strings.Split(body, "\n") {
							line = strings.TrimSpace(line)
							if line == "" {
								continue
							}

							parts := strings.Fields(line)
							if len(parts) == 0 {
								continue
							}

							if parts[0] == "version" {
								fields = parts
								continue
							}

							if fields == nil || len(parts) != len(fields) {
								logger.Warn("skipping line: field count mismatch or no header",
									zap.Int("expected", len(fields)),
									zap.Int("got", len(parts)),
								)
								continue
							}

							buildSpan(fields, traces, parts)
						}
					}
				}
			}

			return traces, nil
		},
		datastreams.Params{
			BufferSize: 128,
			Num:        3,
		},
	)
}

func buildSpan(
	fields []string,
	traces ptrace.Traces,
	values []string,
) {
	record := make(map[string]string, len(fields))
	for i, name := range fields {
		if values[i] != "-" {
			record[name] = values[i]
		}
	}

	rs := traces.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "netobserv")
	ss := rs.ScopeSpans().AppendEmpty()
	ss.Scope().SetName("flowlog.connector")
	span := ss.Spans().AppendEmpty()

	span.SetTraceID(generateTraceID(record))
	span.SetSpanID(generateSpanID(record))
	span.SetName(spanName(record))
	span.SetKind(ptrace.SpanKindClient)

	if v, ok := record["start"]; ok {
		if epoch, err := strconv.ParseInt(v, 10, 64); err == nil {
			span.SetStartTimestamp(pcommon.Timestamp(epoch * 1_000_000_000))
		}
	}
	if v, ok := record["end"]; ok {
		if epoch, err := strconv.ParseInt(v, 10, 64); err == nil {
			span.SetEndTimestamp(pcommon.Timestamp(epoch * 1_000_000_000))
		}
	}

	attrs := span.Attributes()
	for field, value := range record {
		if field == "start" || field == "end" {
			continue
		}
		fm, ok := fieldMapping[field]
		if !ok {
			attrs.PutStr("aws.vpc.flowlog."+field, value)
			continue
		}
		switch fm.typ {
		case fieldTypeInt:
			if v, err := strconv.ParseInt(value, 10, 64); err == nil {
				attrs.PutInt(fm.key, v)
			}
		case fieldTypeString:
			if fm.key == "network.transport" {
				if name, found := ianaProtoName[value]; found {
					attrs.PutStr(fm.key, name)
				} else {
					attrs.PutStr(fm.key, value)
				}
			} else {
				attrs.PutStr(fm.key, value)
			}
		}
	}
}

func spanName(record map[string]string) string {
	proto := "unknown"
	if p, ok := record["protocol"]; ok {
		if name, found := ianaProtoName[p]; found {
			proto = name
		}
	}
	ipVer := "ipv4"
	if t, ok := record["type"]; ok && strings.EqualFold(t, "IPv6") {
		ipVer = "ipv6"
	}
	return fmt.Sprintf("flow_%s_%s", ipVer, proto)
}

func generateTraceID(record map[string]string) pcommon.TraceID {
	h := sha256.New()
	h.Write([]byte(record["srcaddr"]))
	h.Write([]byte(record["dstaddr"]))
	h.Write([]byte(record["srcport"]))
	h.Write([]byte(record["dstport"]))
	h.Write([]byte(record["protocol"]))
	sum := h.Sum(nil)
	var tid pcommon.TraceID
	copy(tid[:], sum[:16])
	return tid
}

func generateSpanID(record map[string]string) pcommon.SpanID {
	h := sha256.New()
	h.Write([]byte(record["start"]))
	h.Write([]byte(record["end"]))
	h.Write([]byte(record["srcaddr"]))
	ts, _ := strconv.ParseInt(record["start"], 10, 64)
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(ts))
	h.Write(b)
	sum := h.Sum(nil)
	var sid pcommon.SpanID
	copy(sid[:], sum[:8])
	return sid
}
