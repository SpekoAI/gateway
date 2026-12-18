// Package jsonkeys refuses JSON documents whose member names two decoders can
// read differently.
//
// encoding/json matches a member to a struct field case-insensitively and
// keeps the last of a repeated member. A vendor's decoder may match exactly
// and keep the first. A relay that validates a frame with one and forwards
// its bytes to the other must refuse every document on which they disagree:
// one in which some object names a member twice, exactly or under case
// folding.
package jsonkeys

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
)

// MaxDepth is the deepest nesting of objects and arrays a document may have.
// It bounds the walk's recursion and the visitor's path. A Meta handshake's
// deepest legitimate member (a tool's JSON Schema) sits well inside it.
const MaxDepth = 64

// Visit is called with each member name and the names of the members that
// enclose it (array elements share their array's path). The path is shared
// by the walk and valid only during the call: copy it to keep it. Returning
// an error refuses the document; returning skip leaves the member's value
// unchecked.
type Visit func(path []string, name string) (skip bool, err error)

// Unambiguous refuses raw unless it is one JSON value, nested at most
// MaxDepth deep, in which no object names a member twice, exactly or under
// Unicode case folding.
func Unambiguous(raw []byte) error { return Walk(raw, nil) }

// Walk is Unambiguous with visit also applied to every member name.
func Walk(raw []byte, visit Visit) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	w := walker{decoder: decoder, visit: visit}
	if err := w.value(0); err != nil {
		return err
	}
	if _, err := decoder.Token(); err == nil {
		return errors.New("trailing content after the JSON value")
	}
	return nil
}

// walker holds one walk's state. path is a single stack of the enclosing
// member names, pushed and popped around each member, so a level costs one
// slot rather than a copy of every name above it.
type walker struct {
	decoder *json.Decoder
	visit   Visit
	path    []string
}

func (w *walker) value(depth int) error {
	token, err := w.decoder.Token()
	if err != nil {
		return err
	}
	if delim, ok := token.(json.Delim); ok && (delim == '{' || delim == '[') && depth >= MaxDepth {
		return fmt.Errorf("the document nests deeper than %d levels", MaxDepth)
	}
	switch token {
	case json.Delim('{'):
		seen := map[string]string{}
		for w.decoder.More() {
			key, err := w.decoder.Token()
			if err != nil {
				return err
			}
			name, _ := key.(string)
			folded := fold(name)
			if previous, ok := seen[folded]; ok {
				return fmt.Errorf("member %q repeats %q", w.joined(name), previous)
			}
			seen[folded] = name
			skip := false
			if w.visit != nil {
				if skip, err = w.visit(w.path, name); err != nil {
					return err
				}
			}
			if skip {
				var ignored json.RawMessage
				if err := w.decoder.Decode(&ignored); err != nil {
					return err
				}
				continue
			}
			w.path = append(w.path, name)
			err = w.value(depth + 1)
			w.path = w.path[:len(w.path)-1]
			if err != nil {
				return err
			}
		}
		_, err = w.decoder.Token() // }
		return err
	case json.Delim('['):
		for w.decoder.More() {
			if err := w.value(depth + 1); err != nil {
				return err
			}
		}
		_, err = w.decoder.Token() // ]
		return err
	}
	return nil
}

// joined is the dotted path of a member named name at the current level.
func (w *walker) joined(name string) string {
	if len(w.path) == 0 {
		return name
	}
	return strings.Join(w.path, ".") + "." + name
}

// fold maps a name to one representative of its case-folding class: each
// rune becomes the smallest rune of its unicode.SimpleFold orbit. That is at
// least as broad as encoding/json's own folding (which also matches the
// Kelvin sign to k and the long s to s), so no two names it matches escape.
func fold(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	for _, r := range name {
		smallest := r
		for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
			smallest = min(smallest, next)
		}
		b.WriteRune(smallest)
	}
	return b.String()
}
