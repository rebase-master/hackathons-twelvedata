package service

import (
	"context"
	"sync"
)

func Each(ctx context.Context, limit, n int, fn func(ctx context.Context, i int) error) error {
	slots := make(chan struct{}, max(1, limit))
	var wg sync.WaitGroup
	var mu sync.Mutex
	var first error
	for i := 0; i < n; i++ {
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			if err := fn(ctx, i); err != nil {
				mu.Lock()
				if first == nil {
					first = err
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return first
}
