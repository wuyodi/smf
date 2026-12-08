package idgenerator

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
)

// The allocator follows free5gc/util/idgenerator; this local version also
// preserves the allocation cursor and holes across SMF checkpoints.
type checkpoint struct {
	Min, Max, Offset int64
	Used             []int64
}

func (g *IDGenerator) IsAllocated(id int64) bool {
	if g == nil {
		return false
	}
	g.lock.Lock()
	defer g.lock.Unlock()
	return id >= g.minValue && id <= g.maxValue && g.usedMap[id-g.minValue]
}

func (g *IDGenerator) MarshalJSON() ([]byte, error) {
	g.lock.Lock()
	defer g.lock.Unlock()
	c := checkpoint{Min: g.minValue, Max: g.maxValue, Offset: g.offset}
	for id := range g.usedMap {
		c.Used = append(c.Used, id)
	}
	sort.Slice(c.Used, func(i, j int) bool { return c.Used[i] < c.Used[j] })
	return json.Marshal(c)
}

func (g *IDGenerator) UnmarshalJSON(data []byte) error {
	var c checkpoint
	if err := json.Unmarshal(data, &c); err != nil {
		return err
	}
	if c.Min < 0 || c.Max < c.Min || c.Max > math.MaxUint32 || c.Offset < 0 || c.Offset > c.Max-c.Min {
		return fmt.Errorf("invalid ID allocator checkpoint range")
	}
	used := make(map[int64]bool, len(c.Used))
	for _, id := range c.Used {
		if id < 0 || id > c.Max-c.Min || used[id] {
			return fmt.Errorf("invalid allocated ID")
		}
		used[id] = true
	}
	g.lock.Lock()
	defer g.lock.Unlock()
	g.minValue, g.maxValue, g.valueRange = c.Min, c.Max, c.Max-c.Min+1
	g.offset, g.usedMap = c.Offset, used
	return nil
}
