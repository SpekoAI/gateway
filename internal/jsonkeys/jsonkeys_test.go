package jsonkeys

import (
	"errors"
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
