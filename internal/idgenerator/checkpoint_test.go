package idgenerator

import (
	"encoding/json"
	"testing"
)

func TestCheckpointPreservesCursorHolesAndExhaustion(t *testing.T) {
	g := NewGenerator(2, 4)
	for i := int64(2); i <= 4; i++ {
		id, err := g.Allocate()
		if err != nil || id != i {
			t.Fatal(id, err)
		}
	}
	g.FreeID(3)
	data, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	var restored IDGenerator
	if err = json.Unmarshal(data, &restored); err != nil {
		t.Fatal(err)
	}
	if !restored.IsAllocated(2) || restored.IsAllocated(3) || !restored.IsAllocated(4) {
		t.Fatal("lost allocation ownership")
	}
	id, err := restored.Allocate()
	if err != nil || id != 3 {
		t.Fatal(id, err)
	}
	if _, err = restored.Allocate(); err == nil {
		t.Fatal("expected exhaustion")
	}
	restored.FreeID(4)
	id, err = restored.Allocate()
	if err != nil || id != 4 {
		t.Fatal(id, err)
	}
	for _, bad := range []string{`{"Min":2,"Max":1}`, `{"Min":2,"Max":4,"Offset":3}`, `{"Min":2,"Max":4,"Used":[0,0]}`, `{"Min":2,"Max":4,"Used":[3]}`} {
		if json.Unmarshal([]byte(bad), &restored) == nil {
			t.Fatal("accepted invalid allocator", bad)
		}
		if !restored.IsAllocated(2) || !restored.IsAllocated(4) {
			t.Fatal("invalid restore changed allocator")
		}
	}
}
