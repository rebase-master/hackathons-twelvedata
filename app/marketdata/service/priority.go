package service

import "context"

type backgroundKey struct{}

func Background(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundKey{}, true)
}

func promote(ctx context.Context, pending *call) {
	if background, _ := ctx.Value(backgroundKey{}).(bool); !background {
		pending.urgent.Store(true)
	}
}

func (g *group) urgent() bool {
	for _, pending := range g.calls {
		if pending.urgent.Load() {
			return true
		}
	}
	return false
}
