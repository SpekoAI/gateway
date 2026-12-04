package ttsoptions

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
)

// The Python SDK reads the neutral table from its own copy; it must be this one.
func TestThePythonSDKMirrorsTheNeutralTable(t *testing.T) {
	t.Parallel()
	const mirror = "../../integrations/python/speko_gateway/tts_neutral.json"
	data, err := os.ReadFile(mirror)
	if err != nil {
		t.Fatal(err)
	}
	var python map[string]protocol.TtsNeutral
	if err := json.Unmarshal(data, &python); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(python, Neutral()) {
		want, _ := json.MarshalIndent(Neutral(), "", "  ")
		t.Fatalf("%s differs from ttsoptions.Neutral; want:\n%s", mirror, want)
	}
}

// Each neutral setting the table offers is one its provider's validator takes, at
// both ends of its range and on its models only.
func TestTheNeutralTableAgreesWithEachValidator(t *testing.T) {
	t.Parallel()
	models := map[string]struct{ served, excepted string }{
		"cartesia":   {"sonic-3.6", ""},
		"elevenlabs": {"eleven_flash_v2_5", "eleven_v3"},
		"gemini":     {"gemini-3.8-flash-tts", ""},
		"minimax":    {"speech-2.8-hd", ""},
		"openai":     {"gpt-4o-mini-tts", "tts-1-hd"},
	}
	for provider, neutral := range Neutral() {
		if !Accepts(provider) {
			t.Fatalf("%s is in the neutral table but takes no settings", provider)
		}
		route := models[provider]
		ask := func(model, key string, value any) error {
			return Validate(provider, model, &protocol.TtsOptions{ProviderOptions: map[string]map[string]any{provider: {key: value}}})
		}
		if speed := neutral.Speed; speed != nil {
			for _, value := range []float64{speed.Min, speed.Max} {
				if err := ask(route.served, speed.Key, value); err != nil {
					t.Fatalf("%s/%s speed %g = %v, want accepted", provider, route.served, value, err)
				}
			}
			if ask(route.served, speed.Key, speed.Max+0.01) == nil || ask(route.served, speed.Key, speed.Min-0.01) == nil {
				t.Fatalf("%s speed outside %g..%g must be refused", provider, speed.Min, speed.Max)
			}
			if route.excepted != "" && (speed.Serves(route.excepted) || ask(route.excepted, speed.Key, speed.Min) == nil) {
				t.Fatalf("%s/%s takes no speed", provider, route.excepted)
			}
		}
		if instructions := neutral.Instructions; instructions != nil {
			if err := ask(route.served, instructions.Key, "Speak warmly.\nSlow down for numbers."); err != nil {
				t.Fatalf("%s/%s instructions = %v, want accepted", provider, route.served, err)
			}
			if route.excepted != "" && (instructions.Serves(route.excepted) || ask(route.excepted, instructions.Key, "Speak warmly.") == nil) {
				t.Fatalf("%s/%s takes no instructions", provider, route.excepted)
			}
		}
	}
}
