package writeback

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/sarchlab/akita/v4/mem/mem"
	"github.com/sarchlab/akita/v4/sim"
)

var fixture = FetchAddConfig{Ports: 2, QueueEntries: 8, IssueIntervalCycles: 1, ALULatencyCycles: 3}

type manualLink struct{ sim.Connection }

func (manualLink) NotifySend()              {}
func (manualLink) NotifyAvailable(sim.Port) {}

func testL2(cfg *FetchAddConfig, size uint64) *Comp {
	b := MakeBuilder().WithEngine(sim.NewSerialEngine()).WithFreq(1500 * sim.MHz).WithNumReqPerCycle(8).
		WithWayAssociativity(1).WithByteSize(size).WithNumMSHREntry(1).
		WithBankLatency(3).WithDirectoryLatency(2).
		WithAddressMapperType("single").WithRemotePorts("dram")
	if cfg != nil {
		b = b.WithFetchAdd(*cfg)
	}
	c := b.Build("L2")
	c.topPort.SetConnection(manualLink{})
	c.bottomPort.SetConnection(manualLink{})
	return c
}

func submit(t *testing.T, c *Comp, reqs ...sim.Msg) {
	t.Helper()
	for _, r := range reqs {
		if c.topPort.Deliver(r) != nil {
			t.Fatal("input full")
		}
	}
}

func load(c *Comp, a uint64) *mem.ReadReq {
	return mem.ReadReqBuilder{}.WithSrc("client").WithDst(c.topPort.AsRemote()).WithAddress(a).WithByteSize(8).Build()
}

func add(c *Comp, a, n uint64) *mem.FetchAddReq {
	return mem.NewFetchAddReq("client", c.topPort.AsRemote(), 0, a, n)
}

func TestFetchAddMixed(t *testing.T) {
	c := testL2(&fixture, 64)
	image := bytes.Repeat([]byte{0xa5}, 64)
	binary.LittleEndian.PutUint64(image[24:], 7)
	write := mem.WriteReqBuilder{}.WithSrc("client").WithDst(c.topPort.AsRemote()).
		WithAddress(96).WithData(make([]byte, 8)).
		WithDirtyMask([]bool{true, false, true, false, false, false, false, false}).Build()
	reqs := []sim.Msg{load(c, 88), add(c, 88, 2), load(c, 88), write, add(c, 88, 3)}
	submit(t, c, reqs...)
	var got, reads, writes int
	want := []uint64{7, 7, 9, 0, 9, 0, 12}
	for tick := 0; tick < 150; tick++ {
		c.Tick()
		r, w := serveMixed(t, c, image)
		reads += r
		writes += w
		for msg := c.topPort.RetrieveOutgoing(); msg != nil; msg = c.topPort.RetrieveOutgoing() {
			if got >= len(reqs) || msg.(sim.Rsp).GetRspTo() != reqs[got].Meta().ID {
				t.Fatalf("unexpected response %d", got)
			}
			if got == 3 {
				if _, ok := msg.(*mem.WriteDoneRsp); !ok {
					t.Fatal("wrong write reply")
				}
			} else if v := binary.LittleEndian.Uint64(msg.(*mem.DataReadyRsp).Data); v != want[got] {
				t.Fatalf("response %d got %d", got, v)
			}
			got++
			if got == 5 || got == 6 {
				addr := uint64(0)
				if got == 6 {
					addr = 88
				}
				r := load(c, addr)
				reqs = append(reqs, r)
				submit(t, c, r)
			}
		}
	}
	expected := bytes.Repeat([]byte{0xa5}, 64)
	binary.LittleEndian.PutUint64(expected[24:], 12)
	expected[32], expected[34] = 0, 0
	if !bytes.Equal(image, expected) || got != 7 || reads != 3 || writes != 1 ||
		len(c.inFlightTransactions) != 0 || len(c.mshr.AllEntries()) != 0 {
		t.Fatalf("responses %d reads %d writes %d data %x", got, reads, writes, image)
	}
}

func TestFetchAddBackpressure(t *testing.T) {
	c := testL2(&fixture, 1024)
	data := make([]byte, 1024)
	binary.LittleEndian.PutUint64(data, ^uint64(0))
	if err := c.InstallColdReadRange(0, 0, data); err != nil {
		t.Fatal(err)
	}
	for c.topPort.CanSend() {
		if c.topPort.Send(mem.WriteDoneRspBuilder{}.WithSrc(c.topPort.AsRemote()).WithDst("client").
			WithRspTo("prior").Build()) != nil {
			t.Fatal("stall setup")
		}
	}
	var reqs []sim.Msg
	for i := 0; i < 8; i++ {
		reqs = append(reqs, add(c, uint64(i*64), 1))
	}
	reqs = append(reqs, add(c, 0, 1))
	submit(t, c, reqs...)
	for tick := 0; tick < 32; tick++ {
		c.Tick()
	}
	if c.atomic.used != 8 || c.topPort.PeekIncoming() != reqs[8] || len(c.atomic.lines) != 8 {
		t.Fatal("missing queue backpressure")
	}
	checkBlocked(t, c)
	for c.topPort.RetrieveOutgoing() != nil {
	}
	got := 0
	for tick := 0; tick < 40; tick++ {
		c.Tick()
		for msg := c.topPort.RetrieveOutgoing(); msg != nil; msg = c.topPort.RetrieveOutgoing() {
			rsp := msg.(*mem.DataReadyRsp)
			want := uint64(0)
			if got == 0 {
				want = ^uint64(0)
			}
			if got >= len(reqs) || rsp.RespondTo != reqs[got].Meta().ID || binary.LittleEndian.Uint64(rsp.Data) != want {
				t.Fatalf("unexpected reply %d", got)
			}
			got++
		}
	}
	if got != 9 || c.atomic.used != 0 || len(c.atomic.lines) != 0 || len(c.inFlightTransactions) != 0 {
		t.Fatal("failed to drain")
	}
	if err := c.ApplyLocalLineRange(0, 0, data, false); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		if binary.LittleEndian.Uint64(data[i*64:]) != 1 {
			t.Fatal("wrong final value")
		}
	}
}

func TestFetchAddTiming(t *testing.T) {
	for _, interval := range []int{1, 4} {
		cfg := fixture
		cfg.IssueIntervalCycles = interval
		c := testL2(&cfg, 256)
		if got, ok := c.FetchAddConfig(); !ok || got != cfg {
			t.Fatal("config")
		}
		if err := c.InstallColdReadRange(0, 0, make([]byte, 256)); err != nil {
			t.Fatal(err)
		}
		ids := map[string]int{}
		for i := 0; i < 4; i++ {
			r := add(c, uint64(i*64), 1)
			ids[r.ID] = i
			submit(t, c, r)
		}
		issued, done := [4]int{}, [4]int{}
		for tick := 1; tick <= 32; tick++ {
			c.Tick()
			for _, l := range c.atomic.lines {
				if l.remaining == 3 {
					issued[ids[l.requests[0].(*transaction).add.ID]] = tick
				}
			}
			for msg := c.topPort.RetrieveOutgoing(); msg != nil; msg = c.topPort.RetrieveOutgoing() {
				done[ids[msg.(sim.Rsp).GetRspTo()]] = tick
			}
		}
		t.Logf("interval %d issued %v completed %v", interval, issued, done)
		for i := range issued {
			if issued[0] == 0 || issued[i] != issued[0]+interval*(i/2) || done[i] != issued[i]+3 {
				t.Fatal("port timing")
			}
		}
	}
}

func TestFetchAddReject(t *testing.T) {
	mustPanic := func(f func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Fatal("expected rejection")
			}
		}()
		f()
	}
	for _, cfg := range []FetchAddConfig{{0, 8, 1, 3}, {2, -1, 1, 3}, {2, 8, 0, 3}, {2, 8, 1, 0}} {
		mustPanic(func() { MakeBuilder().WithFetchAdd(cfg) })
	}
	mustPanic(func() { MakeBuilder().WithFetchAdd(fixture).WithLog2BlockSize(5).Build("bad") })
	c := testL2(nil, 64)
	if _, ok := c.FetchAddConfig(); ok {
		t.Fatal("enabled by default")
	}
	submit(t, c, add(c, 0, 1))
	mustPanic(func() { c.Tick() })
	if len(c.inFlightTransactions) != 0 {
		t.Fatal("accepted without capability")
	}
	for _, a := range []uint64{1, 60, ^uint64(0)} {
		mustPanic(func() { add(c, a, 1) })
		enabled := testL2(&fixture, 64)
		r := add(enabled, 0, 1)
		clone := r.Clone().(*mem.FetchAddReq)
		if clone.ID == r.ID || clone.GetByteSize() != 8 || clone.Operand != 1 {
			t.Fatal("clone")
		}
		clone.Address = a
		submit(t, enabled, clone)
		mustPanic(func() { enabled.Tick() })
		if enabled.atomic.used != 0 || len(enabled.inFlightTransactions) != 0 {
			t.Fatal("accepted invalid request")
		}
	}
}

func TestFetchAddColdClear(t *testing.T) {
	c := testL2(&fixture, 64)
	mask := make([]bool, 64)
	for i := 0; i < 32; i++ {
		mask[i] = true
	}
	clearReq := mem.WriteReqBuilder{}.WithSrc("client").WithDst(c.topPort.AsRemote()).
		WithAddress(6336).WithData(make([]byte, 64)).
		WithDirtyMask(mask).Build()
	reqs := []sim.Msg{add(c, 6360, 2), clearReq, add(c, 6360, 3)}
	submit(t, c, reqs...)
	data := bytes.Repeat([]byte{0xcc}, 64)
	binary.LittleEndian.PutUint64(data[24:], 7)
	got, fills := 0, 0
	for tick := 0; tick < 48; tick++ {
		c.Tick()
		if msg := c.bottomPort.RetrieveOutgoing(); msg != nil {
			r := msg.(*mem.ReadReq)
			if r.Address != 6336 || c.bottomPort.Deliver(r.GenerateRsp(data)) != nil {
				t.Fatal("fill")
			}
			fills++
		}
		for msg := c.topPort.RetrieveOutgoing(); msg != nil; msg = c.topPort.RetrieveOutgoing() {
			if got >= 3 || msg.(sim.Rsp).GetRspTo() != reqs[got].Meta().ID {
				t.Fatal("order")
			}
			if got != 1 && binary.LittleEndian.Uint64(msg.(*mem.DataReadyRsp).Data) != []uint64{7, 0, 0}[got] {
				t.Fatal("wrong old value")
			}
			got++
		}
	}
	image := make([]byte, 64)
	if got != 3 || fills != 1 || c.ApplyLocalLineRange(0, 6336, image, false) != nil {
		t.Fatal("incomplete")
	}
	clear(data[:32])
	binary.LittleEndian.PutUint64(data[24:], 3)
	if !bytes.Equal(image, data) {
		t.Fatalf("bad shared line %x", image)
	}
	for i, dirty := range c.directory.Lookup(0, 6336).DirtyMask {
		if dirty != mask[i] {
			t.Fatal("overwritten neighbor")
		}
	}
}

func serveMixed(t *testing.T, c *Comp, image []byte) (reads, writes int) {
	t.Helper()
	switch r := c.bottomPort.RetrieveOutgoing().(type) {
	case *mem.ReadReq:
		reads++
		if r.AccessByteSize != 64 {
			t.Fatal("wrong fill")
		}
		data := make([]byte, 64)
		if r.Address == 64 {
			copy(data, image)
		}
		if c.bottomPort.Deliver(r.GenerateRsp(data)) != nil {
			t.Fatal("bottom blocked")
		}
	case *mem.WriteReq:
		writes++
		if r.Address != 64 || len(r.Data) != 64 || len(r.DirtyMask) != 64 {
			t.Fatal("bad eviction")
		}
		for i, dirty := range r.DirtyMask {
			if dirty != (i >= 24 && i < 32 || i == 32 || i == 34) {
				t.Fatalf("bad mask at %d", i)
			}
			if dirty {
				image[i] = r.Data[i]
			}
		}
		if c.bottomPort.Deliver(r.GenerateRsp()) != nil {
			t.Fatal("bottom blocked")
		}
	}
	return reads, writes
}

func checkBlocked(t *testing.T, c *Comp) {
	t.Helper()
	for _, line := range c.atomic.lines {
		if !line.block.IsLocked || line.block.IsDirty || !line.issued || line.remaining != 0 {
			t.Fatal("reissue or premature mutation")
		}
	}
	if why, n := c.LineRangePrefix(0, 0, 64, true); why != "cache_busy" || n != 0 {
		t.Fatal("range bypass")
	}
	if c.ApplyLocalLineRange(0, 0, make([]byte, 64), true) == nil {
		t.Fatal("unsafe accelerated overwrite")
	}
}

// Compare a detailed fill and hit with the existing exclusive range API.
// A summarized transfer has no local event clock. Its external cost is
// owned by the bridge, so compare only the subsequent detailed hit time.
func TestFetchAddRangeParity(t *testing.T) {
	for _, cfg := range []*FetchAddConfig{nil, &fixture} {
		for _, fast := range []bool{false, true} {
			c := testL2(cfg, 128)
			data := bytes.Repeat([]byte{42}, 64)
			if fast {
				if err := c.InstallColdReadRange(0, 0, data); err != nil {
					t.Fatal(err)
				}
			} else {
				runRead(t, c, data, true)
			}
			hit := runRead(t, c, data, false)
			image := make([]byte, 64)
			if err := c.ApplyLocalLineRange(0, 0, image, false); err != nil || !bytes.Equal(image, data) {
				t.Fatal("range mismatch")
			}
			b := c.directory.Lookup(0, 0)
			if b.IsDirty || b.IsLocked || b.ReadCount != 0 {
				t.Fatal("wrong state")
			}
			t.Logf("enabled=%t accelerated_fill=%t detailed_hit=%d", cfg != nil, fast, hit)

			if hit != 7 {
				t.Fatal("different hit timing")
			}
		}
	}
}

func runRead(t *testing.T, c *Comp, data []byte, cold bool) int {
	t.Helper()
	r := load(c, 0)
	submit(t, c, r)
	fills := 0
	for tick := 1; tick < 32; tick++ {
		c.Tick()
		if msg := c.bottomPort.RetrieveOutgoing(); msg != nil {
			rd := msg.(*mem.ReadReq)
			if rd.Address != 0 || rd.AccessByteSize != 64 || c.bottomPort.Deliver(rd.GenerateRsp(bytes.Clone(data))) != nil {
				t.Fatal("fill")
			}
			fills++
		}
		if msg := c.topPort.RetrieveOutgoing(); msg != nil {
			rsp := msg.(*mem.DataReadyRsp)
			if rsp.RespondTo != r.ID || !bytes.Equal(rsp.Data, data[:8]) || fills != 0 && !cold || cold && fills != 1 {
				t.Fatal("read")
			}
			t.Logf("cold=%t ticks=%d fills=%d", cold, tick, fills)
			return tick
		}
	}
	t.Fatal("stalled")
	return 0
}

// A refetch may forward the first eviction before its write acknowledgement.
// A second replacement must never expose that older value again.
func TestFetchAddDelayedEviction(t *testing.T) {
	c := testL2(&fixture, 64)
	if err := c.InstallColdReadRange(0, 0, make([]byte, 64)); err != nil {
		t.Fatal(err)
	}
	reqs := []sim.Msg{add(c, 0, 1), load(c, 64), add(c, 0, 2), load(c, 64), add(c, 0, 4)}
	want := []uint64{0, 0, 1, 0, 3}
	submit(t, c, reqs[0])
	var pending *mem.WriteReq
	var got, writes int
	data := make([]byte, 64)
	for tick := 0; tick < 140; tick++ {
		c.Tick()
		switch r := c.bottomPort.RetrieveOutgoing().(type) {
		case *mem.WriteReq:
			if pending != nil {
				t.Fatal("unordered overlapping evictions")
			}
			pending = r
			writes++
		case *mem.ReadReq:
			fill := make([]byte, 64)
			if r.Address == 0 {
				copy(fill, data)
			}
			if c.bottomPort.Deliver(r.GenerateRsp(fill)) != nil {
				t.Fatal("fill")
			}
		}
		if pending != nil && tick >= 72 {
			copy(data, pending.Data)
			if c.bottomPort.Deliver(pending.GenerateRsp()) != nil {
				t.Fatal("ack")
			}
			pending = nil
		}
		if msg := c.topPort.RetrieveOutgoing(); msg != nil {
			rsp := msg.(*mem.DataReadyRsp)
			if rsp.RespondTo != reqs[got].Meta().ID || binary.LittleEndian.Uint64(rsp.Data) != want[got] {
				t.Fatal("stale value")
			}
			got++
			if got < len(reqs) {
				submit(t, c, reqs[got])
			}
		}
	}
	if got != 5 || writes != 2 ||
		c.ApplyLocalLineRange(0, 0, data, false) != nil || binary.LittleEndian.Uint64(data) != 7 {
		t.Fatal("lost update")
	}
}
