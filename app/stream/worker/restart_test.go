package worker

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	stream "github.com/rebase-master/hackathons-twelvedata/app/stream/service"
)

func TestFirstLiveTickAfterRestartIsLaterThanAnythingStored(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	before := startAt(t, path, time.Hour, noon)
	stored := noon.Add(10 * time.Minute)
	if _, err := before.ingest.Ingest(context.Background(), []stream.Tick{{Symbol: "BTC/USD", Price: 1, At: stored, Bucket: stored.Truncate(time.Minute)}}); err != nil {
		t.Fatal(err)
	}
	if err := before.store.Close(); err != nil {
		t.Fatal(err)
	}

	after := startAt(t, path, time.Hour, noon)
	conn := after.server.conn(t)
	after.server.frame(t)
	after.server.push(t, conn, priceEvent("BTC/USD", 2, noon.Truncate(time.Minute)))
	after.eventually("tick ingested after the stored time", func() bool { return after.ingest.Last("BTC/USD").After(stored) })
	if got := after.ingest.Last("BTC/USD"); !got.Equal(stored.Add(time.Millisecond)) {
		t.Fatalf("last = %s, want %s", got, stored.Add(time.Millisecond))
	}
}
