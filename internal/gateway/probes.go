package gateway

import (
	"context"
	"github.com/nguyen-vti/db-gateway/internal/adapters"
)

func Probe(ctx context.Context, u Upstream) error { return adapters.Probe(ctx, u) }
