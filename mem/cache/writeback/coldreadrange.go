package writeback

import (
	"fmt"

	"github.com/sarchlab/akita/v4/mem/cache"
	"github.com/sarchlab/akita/v4/mem/vm"
)

// LineRangePrefix identifies the first homogeneous prefix of an exclusive,
// aligned range. A zero prefix leaves the next line to the detailed pipeline.
// fullWrite requires complete line data and an all-bytes mask for every line.
// The caller must check external queues, grants and backing service eligibility.
func (c *Comp) LineRangePrefix(pid vm.PID, address, length uint64, fullWrite bool) (action string, prefixBytes uint64) {
	dir, ok := c.directory.(*cache.DirectoryImpl)
	if !ok || dir.AddrConverter != nil {
		return "unsupported_directory", 0
	}
	line := uint64(dir.BlockSize)
	if length == 0 || address%line != 0 || length%line != 0 || length-1 > ^uint64(0)-address {
		return "unsupported_range", 0
	}
	wb := c.writeBuffer
	if c.state != cacheStateRunning || len(c.inFlightTransactions) != 0 ||
		len(c.mshr.AllEntries()) != 0 || len(c.evictingList) != 0 ||
		len(wb.pendingEvictions)+len(wb.inflightEviction)+len(wb.inflightFetch) != 0 ||
		c.topPort.PeekIncoming() != nil || c.topPort.PeekOutgoing() != nil ||
		c.bottomPort.PeekIncoming() != nil || c.bottomPort.PeekOutgoing() != nil ||
		c.controlPort.PeekIncoming() != nil || c.controlPort.PeekOutgoing() != nil {
		return "cache_busy", 0
	}
	// Each set is visited at most once per way. Until a mixed action is
	// encountered, all preceding visits were hits or all were misses.
	sets := uint64(dir.NumSets)
	for i := uint64(0); i < min(length, dir.TotalSize())/line; i++ {
		tag := address + i*line
		block := dir.Lookup(pid, tag)
		kind := "resident_read"
		if fullWrite {
			kind = "resident_overwrite"
		}
		if block == nil {
			kind = "cold_read"
			if fullWrite {
				kind = "cold_overwrite"
			}
			set := &dir.Sets[(tag/line)%sets]
			block = rangeVictim(set, i/sets)
			if block.IsValid && block.IsDirty {
				kind = "dirty_victim"
			}
		}
		if block.IsLocked || block.ReadCount != 0 {
			kind = "cache_busy"
		}
		if i == 0 {
			action = kind
		}
		if kind == "dirty_victim" || kind == "cache_busy" || kind != action {
			break
		}
		prefixBytes += line
	}
	return action, prefixBytes
}

// rangeVictim selects invalid ways first, then valid ways in LRU order.
// The caller stops the prefix if the selected block is busy.
func rangeVictim(set *cache.Set, index uint64) *cache.Block {
	for _, valid := range []bool{false, true} {
		for _, block := range set.LRUQueue {
			if block.IsValid != valid {
				continue
			}
			if index == 0 {
				return block
			}
			index--
		}
	}
	return nil
}

// ColdReadRangeFallback preserves the all-or-nothing cold fill API.
func (c *Comp) ColdReadRangeFallback(pid vm.PID, address, length uint64) string {
	if length > c.directory.TotalSize() {
		return "unsupported_range"
	}
	kind, n := c.LineRangePrefix(pid, address, length, false)
	if kind == "cold_read" && n == length {
		return ""
	}
	if kind == "resident_read" {
		return "cached_line"
	}
	if n > 0 {
		return "mixed_range"
	}
	return kind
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

// ApplyLocalLineRange executes an admitted resident read or full overwrite
// without a lower transaction. For reads, data is the caller's output buffer.
// Revalidate at commit so a stale plan cannot silently discard a dirty way.
func (c *Comp) ApplyLocalLineRange(pid vm.PID, address uint64, data []byte, fullWrite bool) error {
	kind, n := c.LineRangePrefix(pid, address, uint64(len(data)), fullWrite)
	if n == 0 || n != uint64(len(data)) || kind == "cold_read" {
		return fmt.Errorf("local range is not executable: %s (%d bytes)", kind, n)
	}
	line := 1 << c.log2BlockSize
	for i := 0; i < len(data); i += line {
		tag := address + uint64(i)
		block := c.directory.Lookup(pid, tag)
		if block == nil {
			block = c.directory.FindVictim(tag)
		}
		if fullWrite {
			if err := c.storage.Write(block.CacheAddress, data[i:i+line]); err != nil {
				return err
			}
			block.Tag, block.PID, block.IsValid, block.IsDirty = tag, pid, true, true
			if len(block.DirtyMask) != line {
				block.DirtyMask = make([]bool, line)
			}
			for j := range block.DirtyMask {
				block.DirtyMask[j] = true
			}
		} else {
			value, err := c.storage.Read(block.CacheAddress, uint64(line))
			if err != nil {
				return err
			}
			copy(data[i:i+line], value)
		}
		c.directory.Visit(block)
	}
	return nil
}
