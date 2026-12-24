package writeback

import (
	"encoding/binary"

	"github.com/sarchlab/akita/v4/mem/cache"
	"github.com/sarchlab/akita/v4/mem/mem"
	"github.com/sarchlab/akita/v4/tracing"
)

// FetchAddConfig specifies additional finite resources beyond normal bank costs.
// A queue slot is held from parser acceptance through response enqueue.
type FetchAddConfig struct {
	Ports, QueueEntries                   int
	IssueIntervalCycles, ALULatencyCycles int
}

// WithFetchAdd enables native uint64 fetch-add on 64-byte lines.
func (b Builder) WithFetchAdd(cfg FetchAddConfig) Builder {
	if cfg.Ports <= 0 || cfg.QueueEntries <= 0 || cfg.IssueIntervalCycles <= 0 || cfg.ALULatencyCycles <= 0 {
		panic("invalid fetch-add resources")
	}
	b.fetchAdd = &cfg
	return b
}

// FetchAddConfig reports the effective resources and capability.
func (c *Comp) FetchAddConfig() (FetchAddConfig, bool) {
	if c.atomic == nil {
		return FetchAddConfig{}, false
	}
	return c.atomic.cfg, true
}

type fetchAddUnit struct {
	cfg      FetchAddConfig
	used     int
	cooldown []int
	lines    []*lockedLine
}

// A miss can contain ordinary accesses on both sides of an add. Keep the
// original MSHR order and the bank lock until every response has been sent.
type lockedLine struct {
	block     *cache.Block
	requests  []interface{}
	remaining int
	issued    bool
}

func newFetchAddUnit(cfg FetchAddConfig) *fetchAddUnit {
	return &fetchAddUnit{cfg: cfg, cooldown: make([]int, cfg.Ports)}
}

func hasFetchAdd(e *cache.MSHREntry) bool {
	for _, r := range e.Requests {
		if r.(*transaction).add != nil {
			return true
		}
	}
	return false
}

func (u *fetchAddUnit) enqueue(b *cache.Block, reqs []interface{}) {
	u.lines = append(u.lines, &lockedLine{block: b, requests: reqs})
}

func (u *fetchAddUnit) issue(line *lockedLine) bool {
	for i, n := range u.cooldown {
		if n == 0 {
			u.cooldown[i] = u.cfg.IssueIntervalCycles
			line.issued = true
			line.remaining = u.cfg.ALULatencyCycles
			return true
		}
	}
	return false
}

func (u *fetchAddUnit) tick(c *Comp) bool {
	progress := false
	for i, n := range u.cooldown {
		if n > 0 {
			u.cooldown[i]--
			progress = true
		}
	}
	pending := u.lines[:0]
	budget := c.numReqPerCycle
	for _, line := range u.lines {
		t := line.requests[0].(*transaction)
		if t.add != nil && !line.issued {
			progress = u.issue(line) || progress
		} else {
			if line.remaining > 0 {
				line.remaining--
				progress = true
			}
			if line.remaining == 0 && budget > 0 && c.topPort.CanSend() {
				line.complete(c, t)
				line.issued = false
				if t.add != nil {
					u.used--
				}
				budget--
				progress = true
				line.requests = line.requests[1:]
			}
		}
		if len(line.requests) > 0 {
			pending = append(pending, line)
		} else {
			line.block.IsLocked = false
		}
	}
	clear(u.lines[len(pending):])
	u.lines = pending
	return progress
}

func (line *lockedLine) complete(c *Comp, t *transaction) {
	b := line.block
	req := t.accessReq()
	_, offset := getCacheLineID(req.GetAddress(), c.log2BlockSize)
	if t.write != nil {
		b.DirtyMask = c.bankStages[0].writeData(b, t.write, offset)
		b.IsDirty = true
		c.mshrStage.respondWrite(t.write)
	} else {
		addr := b.CacheAddress + offset
		data, err := c.storage.Read(addr, req.GetByteSize())
		if err != nil {
			panic(err)
		}
		if t.add != nil {
			var sum [8]byte
			binary.LittleEndian.PutUint64(sum[:], binary.LittleEndian.Uint64(data)+t.add.Operand)
			if err := c.storage.Write(addr, sum[:]); err != nil {
				panic(err)
			}
			if b.DirtyMask == nil {
				b.DirtyMask = make([]bool, 64)
			}
			for i := offset; i < offset+8; i++ {
				b.DirtyMask[i] = true
			}
			b.IsDirty = true
		}
		rsp := mem.DataReadyRspBuilder{}.WithSrc(c.topPort.AsRemote()).WithDst(req.Meta().Src).
			WithRspTo(req.Meta().ID).WithData(data).Build()
		c.topPort.Send(rsp)
		tracing.TraceReqComplete(req, c)
	}
	c.mshrStage.removeTransaction(t)
}
