package ttsoptions

import (
	"math"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
)

// Every option the table lists is one its provider's validator takes, with the
// value kind, range and models the table says, and every provider that takes
// settings has a table.
func TestTheOptionTableAgreesWithEachValidator(t *testing.T) {
	t.Parallel()
	// A model each provider serves with every option it has, unless the option
	// names its own models, and one model no option serves.
	served := map[string]string{"cartesia": "sonic-3.6", "elevenlabs": "eleven_flash_v2_5", "gemini": "gemini-3.8-flash-tts", "openai": "gpt-4o-mini-tts"}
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
		if ask(served[provider], "not_an_option", true) == nil {
			t.Fatalf("%s takes a key outside its table", provider)
		}
		for key, option := range options {
			model := served[provider]
			if len(option.Models) > 0 {
				model = option.Models[0]
				if ask("not-a-model", key, good(option)) == nil {
					t.Fatalf("%s.%s is served on a model outside %v", provider, key, option.Models)
				}
			}
			if err := ask(model, key, good(option)); err != nil {
				t.Fatalf("%s.%s on %s = %v, want accepted", provider, key, model, err)
			}
			for _, except := range option.ExceptModels {
				if ask(except, key, good(option)) == nil {
					t.Fatalf("%s.%s is served on %s, which the table excepts", provider, key, except)
				}
			}
			for _, value := range bad(option) {
				if ask(model, key, value) == nil {
					t.Fatalf("%s.%s takes %#v, which the table rules out", provider, key, value)
				}
			}
			if option.Min != nil {
				for _, value := range []float64{*option.Min, *option.Max} {
					if err := ask(model, key, value); err != nil {
						t.Fatalf("%s.%s = %g: %v, want accepted", provider, key, value, err)
					}
				}
			}
		}
	}
}

func good(option protocol.TtsOption) any {
	switch option.Type {
	case protocol.TtsTypeNumber, protocol.TtsTypeInteger:
		return math.Floor(*option.Max)
	case protocol.TtsTypeBoolean:
		return true
	case protocol.TtsTypeNormalization:
		return "en-IN"
	default:
		return "Speak warmly.\nSlow down for numbers."
	}
}

func bad(option protocol.TtsOption) []any {
	switch option.Type {
	case protocol.TtsTypeNumber:
		return []any{*option.Min - 0.01, *option.Max + 0.01, "1"}
	case protocol.TtsTypeInteger:
		return []any{*option.Min - 1, *option.Max + 1, *option.Min + 0.5}
	case protocol.TtsTypeBoolean:
		return []any{"true", 1}
	case protocol.TtsTypeNormalization:
		return []any{"not a tag", 1}
	default:
		return []any{1, "bell\a"}
	}
}
