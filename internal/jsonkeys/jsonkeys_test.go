package jsonkeys

import (
	"errors"
	"runtime"
	"strings"
	"testing"
)

func TestUnambiguous(t *testing.T) {
	t.Parallel()
	for doc, ok := range map[string]bool{
		`{"type":"a","message":{"type":"b"}}`:   true,
		`[{"a":1},{"a":2}]`:                     true,
		`{"a":{"b":1},"c":{"b":2}}`:             true,
		`"plain"`:                               true,
		`{"type":"a","type":"b"}`:               false,
		`{"type":"a","TYPE":"b"}`:               false,
		`{"a":[{"k":1,"\u212a":2}]}`:            false, // the Kelvin sign folds to k
		`{"s":1,"\u017f":2}`:                    false, // the long s folds to s
		`{"m":{"x":{"y":1,"Y":2}}}`:             false,
		`{"a":1}{"b":2}`:                        false,
		`{"a":1`:                                false,
		`{"message":{"type":"a"},"Message":{}}`: false,
	} {
		if err := Unambiguous([]byte(doc)); (err == nil) != ok {
			t.Errorf("%s: err = %v, want ok=%v", doc, err, ok)
		}
	}
}

func TestWalkVisitsPathsAndSkips(t *testing.T) {
	t.Parallel()
	refuse := errors.New("upper")
	visit := func(path []string, name string) (bool, error) {
		if len(path) == 0 && name == "opaque" {
			return true, nil
		}
		if name != "" && name[0] >= 'A' && name[0] <= 'Z' {
			return false, refuse
		}
		return false, nil
	}
	if err := Walk([]byte(`{"a":[{"b":1}],"opaque":{"Upper":1,"Upper":2}}`), visit); err != nil {
		t.Fatalf("skipped member checked: %v", err)
	}
	if err := Walk([]byte(`{"a":[{"Bad":1}]}`), visit); !errors.Is(err, refuse) {
		t.Fatalf("err = %v, want the visitor's refusal", err)
	}
}

// nested builds depth objects, each naming the next "a", around null.
func nested(depth int) []byte {
	return []byte(strings.Repeat(`{"a":`, depth) + `null` + strings.Repeat(`}`, depth))
}

// Nesting is bounded, and the walk's work with it: a 48 KiB handshake
// nesting a tool schema 8,000 levels deep used to copy the whole ancestor
// path at every level (about 663 MiB). It is now refused within a few
// kilobytes of allocation, while the deepest accepted nesting still gets
// exact visitor paths.
func TestNestingIsBounded(t *testing.T) {
	if err := Unambiguous(nested(MaxDepth)); err != nil {
		t.Fatalf("%d levels refused: %v", MaxDepth, err)
	}
	if err := Unambiguous(nested(MaxDepth + 1)); err == nil || !strings.Contains(err.Error(), "nest") {
		t.Fatalf("%d levels: %v, want a nesting refusal", MaxDepth+1, err)
	}
	arrays := []byte(strings.Repeat(`[`, MaxDepth+1) + strings.Repeat(`]`, MaxDepth+1))
	if err := Unambiguous(arrays); err == nil {
		t.Fatal("arrays nested past the bound were accepted")
	}
	deep := nested(8000)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	err := Unambiguous(deep)
	runtime.ReadMemStats(&after)
	if err == nil {
		t.Fatal("8,000 levels accepted")
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 4<<20 {
		t.Fatalf("refusing %d bytes allocated %d bytes", len(deep), allocated)
	}
	var deepest []string
	if err := Walk(nested(MaxDepth), func(path []string, name string) (bool, error) {
		deepest = append(append([]string(nil), path...), name)
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(deepest) != MaxDepth || deepest[0] != "a" || deepest[MaxDepth-1] != "a" {
		t.Fatalf("deepest visitor path has %d names", len(deepest))
	}
}
