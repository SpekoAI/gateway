// Package sttmeta reads optional provider evidence independently of transcript text.
package sttmeta

import (
	"encoding/json"
	"math"
	"strings"
)

// Probability keeps a measured zero and omits unavailable or malformed scores.
func Probability(raw json.RawMessage) *float64 {
	score := number(raw)
	if score == nil || !(*score >= 0 && *score <= 1) {
		return nil
	}
	return score
}

func number(raw json.RawMessage) *float64 {
	var value *float64
	if json.Unmarshal(raw, &value) != nil {
		return nil
	}
	return value
}

type Word struct {
	Text       string   `json:"text"`
	StartMS    int64    `json:"start_ms"`
	EndMS      int64    `json:"end_ms"`
	Confidence *float64 `json:"confidence,omitempty"`
}

type providerWord struct {
	Word           string          `json:"word"`
	PunctuatedWord string          `json:"punctuated_word"`
	Start          json.RawMessage `json:"start"`
	End            json.RawMessage `json:"end"`
	Confidence     json.RawMessage `json:"confidence"`
}

func visitWords(raw json.RawMessage, visit func(providerWord)) {
	var entries []json.RawMessage
	if json.Unmarshal(raw, &entries) != nil {
		return
	}
	for _, entry := range entries {
		var word providerWord
		if json.Unmarshal(entry, &word) == nil {
			visit(word)
		}
	}
}

// SecondsWords converts vendor-provided second offsets to the relay's
// millisecond wire format, dropping words without a measured ordered span.
func SecondsWords(raw json.RawMessage) []Word {
	var words []Word
	visitWords(raw, func(word providerWord) {
		text := word.PunctuatedWord
		if text == "" {
			text = word.Word
		}
		start, end := number(word.Start), number(word.End)
		if strings.TrimSpace(text) == "" || start == nil || end == nil || *start < 0 || *end < *start ||
			*end > float64(1<<53-1)/1000 {
			return
		}
		words = append(words, Word{Text: text, StartMS: int64(math.Round(*start * 1000)),
			EndMS: int64(math.Round(*end * 1000)), Confidence: Probability(word.Confidence)})
	})
	return words
}

// WordConfidence averages the scores a provider supplied, even when its
// words carry no timing. Turn-end probability is a separate measurement.
func WordConfidence(raw json.RawMessage) *float64 {
	var mean Mean
	visitWords(raw, func(word providerWord) { mean.Add(word.Confidence) })
	return mean.Probability()
}

// Mean averages the usable scores from independently scored parts.
type Mean struct {
	total float64
	count int
}

func (m *Mean) Add(raw json.RawMessage) {
	if score := Probability(raw); score != nil {
		m.total += *score
		m.count++
	}
}

func (m Mean) Probability() *float64 {
	if m.count == 0 {
		return nil
	}
	average := m.total / float64(m.count)
	return &average
}
