package gemini

import (
	"errors"
	"reflect"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
)

func TestTTSInstructionsDirectEachModelAsItTakesDirection(t *testing.T) {
	t.Parallel()
	text, err := ttsInstructions(map[string]any{"instructions": "Speak warmly."})
	if err != nil || text != "Speak warmly." {
		t.Fatalf("instructions = %q, %v", text, err)
	}
	cases := []struct {
		model string
		want  map[string]any
	}{
		{TTSModelFlash38, map[string]any{"text": "Hello.", "speechMetadata": map[string]any{"style": "Speak warmly."}}},
		{TTSModelFlashLite38, map[string]any{"text": "Hello.", "speechMetadata": map[string]any{"style": "Speak warmly."}}},
		// The preview refuses speechMetadata and takes the direction as a prefix.
		{TTSModel, map[string]any{"text": "Speak warmly.:\n\"Hello.\""}},
	}
	for _, c := range cases {
		if got := ttsPart(c.model, text, "Hello."); !reflect.DeepEqual(got, c.want) {
			t.Fatalf("%s part = %v, want %v", c.model, got, c.want)
		}
	}
	if got := ttsPart(TTSModelFlash38, "", "Hello."); !reflect.DeepEqual(got, map[string]any{"text": "Hello."}) {
		t.Fatalf("no instructions = %v", got)
	}
	var refusal *protocol.TtsOptionError
	if err := ValidateTTSOptions(TTSModel, map[string]any{"speed": 1.1}); !errors.As(err, &refusal) || refusal.Option() != "provider_options.gemini.speed" {
		t.Fatalf("speed = %v, want a refusal naming it", err)
	}
}
