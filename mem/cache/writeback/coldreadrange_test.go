package writeback

import (
	"bytes"
	"testing"

	"github.com/sarchlab/akita/v4/mem/mem"
	"github.com/sarchlab/akita/v4/sim"
)

func TestColdReadRangeHonorsActualState(t *testing.T) {
	c := MakeBuilder().WithEngine(sim.NewSerialEngine()).WithByteSize(256).
		WithWayAssociativity(2).WithAddressToPortMapper(&mem.SinglePortMapper{}).Build("LLC")
	image := make([]byte, 256)
	for i := range image {
		image[i] = byte(i)
	}
	if err := c.InstallColdReadRange(0, 64, image); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		tag := uint64(64 + i*64)
		block := c.directory.Lookup(0, tag)
		if block == nil || block.IsDirty || block.IsLocked {
			t.Fatalf("line %#x not installed clean", tag)
		}
		data, err := c.storage.Read(block.CacheAddress, 64)
		if err != nil || !bytes.Equal(data, image[i*64:(i+1)*64]) {
			t.Fatalf("line %#x: %x, %v", tag, data, err)
		}
	}
	if why := c.ColdReadRangeFallback(0, 128, 64); why != "cached_line" {
		t.Fatal(why)
	}
	victim := c.directory.FindVictim(320)
	victim.IsDirty = true
	if why := c.ColdReadRangeFallback(0, 320, 128); why != "dirty_victim" {
		t.Fatal(why)
	}
	if err := c.InstallColdReadRange(0, 320, image[:128]); err == nil || !victim.IsDirty || c.directory.Lookup(0, 320) != nil {
		t.Fatal("dirty fallback changed the cache")
	}
	if why := c.ColdReadRangeFallback(0, 384, 64); why != "" {
		t.Fatalf("dirty line outside the selected set blocked a cold fill: %s", why)
	}
	victim.IsDirty = false
	protectedTag := victim.Tag
	c.directory.Visit(victim)
	other := c.directory.FindVictim(320)
	if other == victim {
		t.Fatal("test requires two different ways in the same set")
	}
	if err := c.InstallColdReadRange(0, 320, image[:64]); err != nil || c.directory.Lookup(0, protectedTag) != victim || c.directory.Lookup(0, 320) != other {
		t.Fatal("replacement did not respect the old LRU order", err)
	}
	c.mshr.Add(0, 448)
	if why := c.ColdReadRangeFallback(0, 448, 64); why != "cache_busy" {
		t.Fatal(why)
	}
}
