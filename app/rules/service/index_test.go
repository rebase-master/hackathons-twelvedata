package service

import (
	"context"
	"reflect"
	"testing"
)

func TestIndexIsRebuiltFromTheTableAfterRestart(t *testing.T) {
	path := tempPath(t)
	ctx := context.Background()
	first, _ := newService(t, path)
	kept, err := first.Create(ctx, "u1", []byte(body(`["EVAL:A", "BTC/USD"]`, cmp)))
	if err != nil {
		t.Fatal(err)
	}
	gone, err := first.Create(ctx, "u1", []byte(body(`["ETH/USD"]`, cmp)))
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Delete(ctx, "u1", gone.RuleID); err != nil {
		t.Fatal(err)
	}

	second, _ := newService(t, path)
	for _, symbol := range []string{"EVAL:A", "BTC/USD"} {
		if got := second.Rules(symbol); len(got) != 1 || got[0].RuleID != kept.RuleID || got[0].Mode != ModeStream {
			t.Fatalf("%s: rules = %+v", symbol, got)
		}
	}
	if got := second.Rules("ETH/USD"); len(got) != 0 {
		t.Fatalf("deleted rule is back: %+v", got)
	}
	symbols := second.Symbols(ModeStream)
	if len(symbols) != 2 {
		t.Fatalf("symbols = %v", symbols)
	}
	listed, err := second.List(ctx, "u1")
	if err != nil || len(listed) != 1 || !reflect.DeepEqual(listed[0].Raw, kept.Raw) {
		t.Fatalf("list = %+v, err %v", listed, err)
	}
}
