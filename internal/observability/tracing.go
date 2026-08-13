package observability

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/sdk/trace"
)

type Tracer struct {
	provider *trace.TracerProvider
}

func NewTracer() *Tracer {
	provider := trace.NewTracerProvider()
	otel.SetTracerProvider(provider)
	return &Tracer{provider: provider}
}

func (t *Tracer) Shutdown(ctx context.Context) error {
	if t.provider == nil {
		return nil
	}
	return t.provider.Shutdown(ctx)
}
