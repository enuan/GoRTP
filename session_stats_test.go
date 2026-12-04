package rtp

import (
	"testing"
	"time"
)

func TestGetStatsAllowsConcurrentStreamRemoval(t *testing.T) {
	const ssrc = 1
	stream := newSsrcStreamIn(&Address{}, ssrc)
	rs := &Session{streamsIn: streamInMap{0: stream}}

	snapshotReady := make(chan struct{})
	resumeSampling := make(chan struct{})
	sampled := make(chan SessionStats, 1)
	stream.Lock()
	go func() {
		sampled <- sampleSessionStats(func() ([]streamEntry, []streamEntry) {
			inbound, outbound := rs.snapshotStreams()
			close(snapshotReady)
			<-resumeSampling
			return inbound, outbound
		})
	}()
	select {
	case <-snapshotReady:
	case <-time.After(time.Second):
		stream.Unlock()
		close(resumeSampling)
		t.Fatal("sampling could not take a snapshot while the stream was locked")
	}

	// Removal must be able to update the map while the stream remains locked.
	removed := make(chan struct{})
	go func() {
		rs.removeStream(rs.streamsIn, streamEntry{index: 0, stream: stream})
		close(removed)
	}()
	select {
	case <-removed:
	case <-time.After(time.Second):
		stream.Unlock()
		close(resumeSampling)
		t.Fatal("sampling held the stream map lock after taking the snapshot")
	}
	stream.Unlock()
	close(resumeSampling)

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

func TestGetStatsSkipsStreamConvertedAfterSnapshot(t *testing.T) {
	const oldSSRC = 1
	old := newSsrcStreamOut(&Address{}, oldSSRC, 1)
	old.SetPayloadType(0)
	rs := &Session{streamsIn: make(streamInMap), streamsOut: streamOutMap{0: old}}
	var replacement *SsrcStream

	stats := sampleSessionStats(func() ([]streamEntry, []streamEntry) {
		inbound, outbound := rs.snapshotStreams()
		replacement = rs.replaceStream(old)
		rs.removeStream(rs.streamsOut, outbound[0])
		return inbound, outbound
	})
	if len(stats.Outbound) != 0 {
		t.Fatalf("outbound sample includes a converted stream: %+v", stats.Outbound)
	}
	stats = rs.GetStats()
	if len(stats.Inbound) != 1 || stats.Inbound[0].Ssrc != oldSSRC {
		t.Fatalf("converted stream is missing from the new inbound sample: %+v", stats.Inbound)
	}
	if len(stats.Outbound) != 1 || stats.Outbound[0].Ssrc != replacement.Ssrc() {
		t.Fatalf("replaced index is missing its new output stream: %+v", stats.Outbound)
	}
}

func TestDlrrReportSkipsStreamConvertedAfterSnapshot(t *testing.T) {
	const oldSSRC, activeSSRC = 1, 2
	old := newSsrcStreamOut(&Address{}, oldSSRC, 1)
	old.SetPayloadType(0)
	old.streamStatus = active
	current := newSsrcStreamOut(&Address{}, activeSSRC, 1)
	current.streamStatus = active
	rs := &Session{streamsIn: make(streamInMap), streamsOut: streamOutMap{0: old, 1: current}}

	_, outbound := rs.snapshotStreams()
	rs.replaceStream(old)

	report := buildDlrrReport(outbound, time.Now().UnixNano())
	if report == nil {
		t.Fatal("expected an XR DLRR report for the active output stream")
	}
	defer report.FreePacket()
	if got := report.Ssrc(0); got != activeSSRC {
		t.Fatalf("report SSRC = %d, want %d", got, activeSSRC)
	}
	blocks := report.toExtReport(rtcpHeaderLength + rtcpSsrcLength).dlrrs()
	if len(blocks) != 1 || blocks[0][0] != activeSSRC {
		t.Fatalf("report should include only the active output stream, got %v", blocks)
	}
}
