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

func TestMixedRangeStopsBeforeDirtyVictimAndResumes(t *testing.T) {
	c := MakeBuilder().WithEngine(sim.NewSerialEngine()).WithByteSize(256).
		WithWayAssociativity(2).WithAddressToPortMapper(&mem.SinglePortMapper{}).Build("Mixed")
	cold := bytes.Repeat([]byte{0xd3}, 256)
	if err := c.InstallColdReadRange(0, 0, cold); err != nil {
		t.Fatal(err)
	}
	// Set 1's oldest line will be the second victim in a sweep from 256.
	c.directory.Lookup(0, 64).IsDirty = true
	if kind, n := c.LineRangePrefix(0, 256, 256, false); kind != "cold_read" || n != 64 {
		t.Fatalf("cold prefix %s %d", kind, n)
	}
	if err := c.InstallColdReadRange(0, 256, cold[:64]); err != nil {
		t.Fatal(err)
	}
	if kind, n := c.LineRangePrefix(0, 320, 192, false); kind != "dirty_victim" || n != 0 {
		t.Fatalf("resume point %s %d", kind, n)
	}
	if c.directory.Lookup(0, 64) == nil || !c.directory.Lookup(0, 64).IsDirty {
		t.Fatal("partial advance lost dirty victim")
	}
	read := make([]byte, 128)
	if err := c.ApplyLocalLineRange(0, 64, read, false); err != nil || !bytes.Equal(read, cold[:128]) {
		t.Fatalf("warm read %v", err)
	}
	write := bytes.Repeat([]byte{0x47}, 128)
	if err := c.ApplyLocalLineRange(0, 64, write, true); err != nil {
		t.Fatal(err)
	}
	if err := c.ApplyLocalLineRange(0, 64, read, false); err != nil || !bytes.Equal(read, write) {
		t.Fatalf("updated read %v", err)
	}
	for _, addr := range []uint64{64, 128} {
		b := c.directory.Lookup(0, addr)
		if !b.IsDirty || len(b.DirtyMask) != 64 {
			t.Fatal("missing dirty line")
		}
		for _, set := range b.DirtyMask {
			if !set {
				t.Fatal("lost byte mask")
			}
		}
	}
}

func TestColdOverwriteSkipsOldBytesAndPreservesNextHit(t *testing.T) {
	c := MakeBuilder().WithEngine(sim.NewSerialEngine()).WithByteSize(256).
		WithWayAssociativity(2).WithAddressToPortMapper(&mem.SinglePortMapper{}).Build("Overwrite")
	original := bytes.Repeat([]byte{9}, 64)
	if err := c.InstallColdReadRange(0, 64, original); err != nil {
		t.Fatal(err)
	}
	if kind, n := c.LineRangePrefix(0, 0, 256, true); kind != "cold_overwrite" || n != 64 {
		t.Fatalf("mixed prefix %s %d", kind, n)
	}
	data := bytes.Repeat([]byte{11}, 64)
	if err := c.ApplyLocalLineRange(0, 0, data, true); err != nil {
		t.Fatal(err)
	}
	if err := c.ApplyLocalLineRange(0, 64, data, false); err != nil || !bytes.Equal(data, original) {
		t.Fatalf("next hit %v", err)
	}
}
