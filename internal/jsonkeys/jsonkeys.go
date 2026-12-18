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

// Visit is called with each member name and the names of the members that
// enclose it (array elements share their array's path). Returning an error
// refuses the document; returning skip leaves the member's value unchecked.
type Visit func(path []string, name string) (skip bool, err error)

// Unambiguous refuses raw unless it is one JSON value in which no object
// names a member twice, exactly or under Unicode case folding.
func Unambiguous(raw []byte) error { return Walk(raw, nil) }

// Walk is Unambiguous with visit also applied to every member name.
func Walk(raw []byte, visit Visit) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := walkValue(decoder, nil, visit); err != nil {
		return err
	}
	if _, err := decoder.Token(); err == nil {
		return errors.New("trailing content after the JSON value")
	}
	return nil
}

func walkValue(decoder *json.Decoder, path []string, visit Visit) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('{'):
		seen := map[string]string{}
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return err
			}
			name, _ := key.(string)
			folded := fold(name)
			if previous, ok := seen[folded]; ok {
				return fmt.Errorf("member %q repeats %q", strings.Join(append(path, name), "."), previous)
			}
			seen[folded] = name
			skip := false
			if visit != nil {
				if skip, err = visit(path, name); err != nil {
					return err
				}
			}
			if skip {
				var ignored json.RawMessage
				if err := decoder.Decode(&ignored); err != nil {
					return err
				}
				continue
			}
			if err := walkValue(decoder, append(path[:len(path):len(path)], name), visit); err != nil {
				return err
			}
		}
		_, err = decoder.Token() // }
		return err
	case json.Delim('['):
		for decoder.More() {
			if err := walkValue(decoder, path, visit); err != nil {
				return err
			}
		}
		_, err = decoder.Token() // ]
		return err
	}
	return nil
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
