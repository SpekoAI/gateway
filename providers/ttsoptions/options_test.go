package ttsoptions

import (
	"errors"
	"math"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
)

// Models of every family the validators tell apart, served or not, checked
// independently of the table's own model lists.
var probeModels = []string{
	"sonic-2", "sonic-3", "sonic-3.5", "sonic-3.6", " sonic-3.6-2026 ",
	"eleven_flash_v2_5", "eleven_multilingual_v2", "eleven_v3", "eleven_v4_turbo",
	"gpt-4o-mini-tts", "tts-1", "tts-1-hd",
	"gemini-3.8-flash-tts", "gemini-2.5-flash-preview-tts",
}

// Every option name any validator has taken, and names none takes: a row
// dropped from the table while its validator still takes it fails below.
var probeKeys = []string{
	"normalization", "max_buffer_delay_ms", "speed", "stability", "similarity_boost", "style",
	"use_speaker_boost", "instructions", "volume", "emotion", "pitch",
}

// The table is what each validator takes: the keys, on which models, the kind
// of value and its exact bounds.
func TestTheOptionTableAgreesWithEachValidator(t *testing.T) {
	t.Parallel()
	table := Options()
	for _, provider := range Providers() {
		if _, ok := table[provider]; !ok {
			t.Fatalf("%s takes settings but has no option table", provider)
		}
	}
	for provider, options := range table {
		if !Accepts(provider) {
			t.Fatalf("%s has an option table but takes no settings", provider)
		}
		ask := func(model, key string, value any) error {
			return Validate(provider, model, &protocol.TtsOptions{ProviderOptions: map[string]map[string]any{provider: {key: value}}})
		}
		assertNamesExactly(t, provider, options, ask)
		for key := range options {
			if !slices.Contains(probeKeys, key) {
				t.Fatalf("%s.%s is missing from probeKeys", provider, key)
			}
		}
		for _, key := range probeKeys {
			option, listed := options[key]
			for _, model := range probeModels {
				if !listed {
					for _, value := range []any{true, 1.0, 1000.0, "auto", "Speak warmly."} {
						if ask(model, key, value) == nil {
							t.Fatalf("%s.%s = %#v is taken on %s but missing from the table", provider, key, value, model)
						}
					}
					continue
				}
				accepted := ask(model, key, good(t, option)) == nil
				if accepted != option.Serves(model) {
					t.Fatalf("%s.%s on %q: validator accepts=%v, table serves=%v", provider, key, model, accepted, option.Serves(model))
				}
				if !accepted {
					continue
				}
				for _, value := range accept(option) {
					if err := ask(model, key, value); err != nil {
						t.Fatalf("%s.%s = %#v on %s: %v, want accepted", provider, key, value, model, err)
					}
				}
				for _, value := range refuse(option) {
					if ask(model, key, value) == nil {
						t.Fatalf("%s.%s takes %#v on %s, which the table rules out", provider, key, value, model)
					}
				}
			}
		}
	}
}

// An unknown key's refusal names the keys the validator takes; they are the
// table's, so an option added to a validator and its message must reach the table.
func assertNamesExactly(t *testing.T, provider string, options map[string]protocol.TtsOption, ask func(model, key string, value any) error) {
	t.Helper()
	var refusal *protocol.TtsOptionError
	if err := ask("sonic-3.6", "not_an_option", true); !errors.As(err, &refusal) {
		t.Fatalf("%s takes a key outside its table: %v", provider, err)
	}
	_, list, ok := strings.Cut(refusal.Detail, "accepts only ")
	if !ok {
		t.Fatalf("%s: unknown-key refusal %q names no keys", provider, refusal.Detail)
	}
	named := strings.FieldsFunc(strings.ReplaceAll(list, " and ", ","), func(r rune) bool { return r == ',' || r == ' ' })
	keys := make([]string, 0, len(options))
	for key := range options {
		keys = append(keys, key)
	}
	sort.Strings(named)
	sort.Strings(keys)
	if !slices.Equal(named, keys) {
		t.Fatalf("%s validator names %v, table lists %v", provider, named, keys)
	}
}

func good(t *testing.T, option protocol.TtsOption) any {
	switch option.Type {
	case protocol.TtsTypeNumber, protocol.TtsTypeInteger:
		return *option.Max
	case protocol.TtsTypeBoolean:
		return true
	case protocol.TtsTypeNormalization:
		return "en-IN"
	case protocol.TtsTypeInstructions:
		return "Speak warmly.\nSlow down for numbers."
	}
	t.Fatalf("unknown option type %q", option.Type)
	return nil
}

// Values the option takes: both bounds, and a fraction for a number.
func accept(option protocol.TtsOption) []any {
	switch option.Type {
	case protocol.TtsTypeNumber:
		return []any{*option.Min, *option.Max, *option.Min + (*option.Max-*option.Min)*0.37}
	case protocol.TtsTypeInteger:
		return []any{*option.Min, *option.Max, math.Floor((*option.Min + *option.Max) / 2)}
	case protocol.TtsTypeBoolean:
		return []any{true, false}
	case protocol.TtsTypeNormalization:
		return []any{"auto", "off", "en"}
	}
	return []any{"Speak warmly.\tSlowly.", strings.Repeat("a", protocol.MaxTtsInstructions)}
}

// Values it refuses: the nearest numbers past each bound, a fraction for an
// integer, and other kinds of value.
func refuse(option protocol.TtsOption) []any {
	switch option.Type {
	case protocol.TtsTypeNumber:
		return []any{math.Nextafter(*option.Min, math.Inf(-1)), math.Nextafter(*option.Max, math.Inf(1)), "1", true}
	case protocol.TtsTypeInteger:
		return []any{*option.Min - 1, *option.Max + 1, *option.Min + 0.5, "1"}
	case protocol.TtsTypeBoolean:
		return []any{"true", 1.0}
	case protocol.TtsTypeNormalization:
		return []any{"not a tag", 1.0}
	}
	return []any{1.0, "bell\a", strings.Repeat("a", protocol.MaxTtsInstructions+1)}
}
