package writeback

import (
	"fmt"

	"github.com/sarchlab/akita/v4/mem/cache"
	"github.com/sarchlab/akita/v4/mem/vm"
)

// ColdReadRangeFallback checks an isolated, ordered run of whole-line reads.
// An empty reason means that all lines miss and all victims are clean. The
// caller owns the external grant, competing traffic, backing bytes and time.
// Restricting a run to one cache capacity makes each chosen way distinct.
func (c *Comp) ColdReadRangeFallback(pid vm.PID, address, length uint64) string {
	dir, ok := c.directory.(*cache.DirectoryImpl)
	if !ok || dir.AddrConverter != nil {
		return "unsupported_directory"
	}
	line := uint64(dir.BlockSize)
	if length == 0 || length > dir.TotalSize() || address%line != 0 ||
		length%line != 0 || length-1 > ^uint64(0)-address {
		return "unsupported_range"
	}
	wb := c.writeBuffer
	if c.state != cacheStateRunning || len(c.inFlightTransactions) != 0 ||
		len(c.mshr.AllEntries()) != 0 || len(c.evictingList) != 0 ||
		len(wb.pendingEvictions)+len(wb.inflightEviction)+len(wb.inflightFetch) != 0 ||
		c.topPort.PeekIncoming() != nil || c.topPort.PeekOutgoing() != nil ||
		c.bottomPort.PeekIncoming() != nil || c.bottomPort.PeekOutgoing() != nil ||
		c.controlPort.PeekIncoming() != nil || c.controlPort.PeekOutgoing() != nil {
		return "cache_busy"
	}
	sets, lines := uint64(dir.NumSets), length/line
	for i := uint64(0); i < min(sets, lines); i++ {
		set := &dir.Sets[(address/line+i)%sets]
		var empty uint64
		for _, block := range set.Blocks {
			if block.IsLocked || block.ReadCount != 0 {
				return "cache_busy"
			}
			if !block.IsValid {
				empty++
			} else if block.PID == pid && block.Tag >= address && block.Tag-address < length {
				return "cached_line"
			}
		}
		visits := 1 + (lines-1-i)/sets
		if visits <= empty {
			continue
		}
		remaining := visits - empty
		for _, block := range set.LRUQueue {
			if !block.IsValid {
				continue
			}
			if block.IsDirty {
				return "dirty_victim"
			}
			remaining--
			if remaining == 0 {
				break
			}
		}
	}
	return ""
}

// InstallColdReadRange installs the data returned by a summarized lower read
// in the live cache. Call at completion, with exclusive ownership; no event
// or lower transaction is issued. A storage error is terminal for the caller.
func (c *Comp) InstallColdReadRange(pid vm.PID, address uint64, data []byte) error {
	if reason := c.ColdReadRangeFallback(pid, address, uint64(len(data))); reason != "" {
		return fmt.Errorf("cold read range cannot be installed: %s", reason)
	}
	line := 1 << c.log2BlockSize
	for offset := 0; offset < len(data); offset += line {
		tag := address + uint64(offset)
		block := c.directory.FindVictim(tag)
		if err := c.storage.Write(block.CacheAddress, data[offset:offset+line]); err != nil {
			return err
		}
		block.PID, block.Tag = pid, tag
		block.IsValid, block.IsDirty = true, false
		block.DirtyMask = nil
		c.directory.Visit(block)
	}
	return nil
}
