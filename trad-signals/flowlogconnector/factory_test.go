package flowlogconnector

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.uber.org/zap/zaptest"
)

func TestNewFactory(t *testing.T) {
	f := NewFactory()
	require.NotNil(t, f)
	assert.Equal(t, component.MustNewType("flowlog"), f.Type())
}

func TestCreateDefaultConfig(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns non-nil Config pointer"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig()
			require.NotNil(t, cfg)
			assert.IsType(t, &Config{}, cfg)
		})
	}
}

func TestCreateLogsToTraces(t *testing.T) {
	tests := []struct {
		name string
		cfg  component.Config
	}{
		{
			name: "creates connector with valid config",
			cfg:  &Config{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &consumertest.TracesSink{}
			var set connector.Settings
			set.Logger = zaptest.NewLogger(t)

			c, err := createLogsToTraces(context.Background(), set, tt.cfg, sink)

			require.NoError(t, err)
			assert.NotNil(t, c)
		})
	}
}
