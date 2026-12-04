package rtp

import (
	"runtime"
	"testing"
	"time"
)

func TestGetStatsAllowsConcurrentStreamRemoval(t *testing.T) {
	const ssrc = 1
	stream := newSsrcStreamIn(&Address{}, ssrc)
	rs := &Session{streamsIn: streamInMap{0: stream}}

	stream.Lock()
	started := make(chan struct{})
	sampled := make(chan SessionStats, 1)
	go func() {
		close(started)
		sampled <- rs.GetStats()
	}()
	<-started
	runtime.Gosched()

	// Removal must be able to update the map while sampling is waiting on
	// the stream lock. Release the stream on timeout to let both goroutines exit.
	removed := make(chan struct{})
	go func() {
		rs.streamsMapMutex.Lock()
		delete(rs.streamsIn, 0)
		rs.streamsMapMutex.Unlock()
		close(removed)
	}()
	select {
	case <-removed:
		stream.Unlock()
	case <-time.After(time.Second):
		stream.Unlock()
		t.Fatal("sampling held the stream map lock while waiting for the stream")
	}

	select {
	case stats := <-sampled:
		if len(stats.Inbound) != 1 || stats.Inbound[0].Ssrc != ssrc {
			t.Fatalf("expected a sample of the stream before removal, got %+v", stats.Inbound)
		}
	case <-time.After(time.Second):
		t.Fatal("sampling did not finish")
	}
	if stats := rs.GetStats(); len(stats.Inbound) != 0 {
		t.Fatalf("removed stream appeared in a new sample: %+v", stats.Inbound)
	}
}
