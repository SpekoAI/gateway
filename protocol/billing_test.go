package protocol

import (
	"strings"
	"testing"
)

func TestBillingCumulativeEvidence(t *testing.T) {
	first := BillingObservation{OperationID: "response-1", Model: "model", Mode: "streaming", Quantities: map[string]int64{"input_audio_tokens": 1000}}
	next := first.Clone()
	next.Quantities["input_audio_tokens"] = 3000
	next.Quantities["output_tokens"] = 0
	next.Complete = true
	merged, err := MergeBillingObservation(first, next)
	if err != nil || merged.Quantities["input_audio_tokens"] != 3000 {
		t.Fatalf("%+v %v", merged, err)
	}
	duplicate, err := MergeBillingObservation(merged, next)
	if err != nil || duplicate.Quantities["input_audio_tokens"] != 3000 {
		t.Fatal("duplicate was not idempotent")
	}
	next.Quantities["input_audio_tokens"] = 4000
	if _, err := MergeBillingObservation(merged, next); err == nil {
		t.Fatal("accepted change to final evidence")
	}
	if _, err := MergeBillingObservation(merged, first); err == nil {
		t.Fatal("accepted regression")
	}
	if merged.Quantities["input_audio_tokens"] != 3000 {
		t.Fatal("caller mutation changed frozen evidence")
	}
}

func TestBillingEvidenceValidation(t *testing.T) {
	op := BillingObservation{OperationID: "op", Model: "model", Mode: "sync", Complete: true, Quantities: map[string]int64{"characters": 0}}
	if err := (BillingReport{Revision: BillingRevision, Complete: true, Operations: []BillingObservation{op}}).Validate(); err != nil {
		t.Fatal(err)
	}
	for _, report := range []BillingReport{
		{Revision: 2, Complete: true, Operations: []BillingObservation{op}},
		{Revision: 1, Complete: true},
		{Revision: 1, Complete: true, Operations: []BillingObservation{op, op}},
	} {
		if report.Validate() == nil {
			t.Fatalf("accepted invalid report %+v", report)
		}
	}
	for _, q := range []map[string]int64{{}, {"characters": -1}, {"customer_charge": 1000}} {
		bad := op
		bad.Quantities = q
		if bad.Validate() == nil {
			t.Fatalf("accepted invalid quantities %v", q)
		}
	}
}

func TestBillingQuantityPrecisionCanIncreaseWithoutDoubleCounting(t *testing.T) {
	old := BillingObservation{OperationID: "request", Model: "asr", Mode: "batch", Quantities: map[string]int64{"duration_seconds": 1000}}
	next := old.Clone()
	next.Quantities["duration_seconds"] = 1000125000
	next.QuantityDenominators = map[string]int64{"duration_seconds": 1000000000}
	next.Complete = true
	merged, err := MergeBillingObservation(old, next)
	if err != nil || merged.QuantityDenominator("duration_seconds") != 1000000000 {
		t.Fatalf("%+v %v", merged, err)
	}
	next.QuantityDenominators["duration_seconds"] = 100000000
	if _, err := MergeBillingObservation(merged, next); err == nil {
		t.Fatal("accepted changed final duration")
	}
}

func TestProviderCostEvidencePreservesExactUSD(t *testing.T) {
	old := BillingObservation{OperationID: "request", Model: "tts", Mode: "streaming", Quantities: map[string]int64{}}
	next := old.Clone()
	// $0.001 minimum plus a $0.000015 creator fee, without floating point.
	next.Quantities["provider_cost_usd"] = 1015000
	next.QuantityDenominators = map[string]int64{"provider_cost_usd": 1000000000}
	next.Complete = true
	merged, err := MergeBillingObservation(old, next)
	if err != nil || merged.Quantities["provider_cost_usd"] != 1015000 || merged.QuantityDenominator("provider_cost_usd") != 1000000000 {
		t.Fatalf("%+v %v", merged, err)
	}
	next.Quantities["provider_cost_usd"]--
	if _, err := MergeBillingObservation(merged, next); err == nil {
		t.Fatal("accepted change to final provider cost")
	}
	for _, quantity := range []int64{-1} {
		next.Quantities["provider_cost_usd"] = quantity
		if next.Validate() == nil {
			t.Fatal("accepted negative provider cost")
		}
	}
	next.Quantities["provider_cost_usd"] = 1
	next.QuantityDenominators["provider_cost_usd"] = 1000000001
	if next.Validate() == nil {
		t.Fatal("accepted unbounded USD denominator")
	}
}

func TestBillingServedModel(t *testing.T) {
	op := BillingObservation{OperationID: "op", Model: "universal-3-5-pro", Mode: "batch", Quantities: map[string]int64{"duration_seconds": 1000}}
	served := op.Clone()
	served.ServedModel = "universal-2"
	if err := served.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{" ", "universal-3-5-pro", strings.Repeat("m", 257), "bad\xff"} {
		invalid := op.Clone()
		invalid.ServedModel = bad
		if invalid.Validate() == nil {
			t.Fatalf("accepted served model %q", bad)
		}
	}
	unnamed := served.Clone()
	unnamed.Model = ""
	if unnamed.Validate() == nil {
		t.Fatal("accepted a served model without a model")
	}
	// It may appear on an incomplete operation, then cannot change or disappear.
	if _, err := MergeBillingObservation(op, served); err != nil {
		t.Fatal(err)
	}
	for _, next := range []string{"", "universal-3"} {
		changed := served.Clone()
		changed.ServedModel = next
		if _, err := MergeBillingObservation(served, changed); err == nil {
			t.Fatalf("accepted served model change to %q", next)
		}
	}
	complete := op.Clone()
	complete.Complete = true
	late := complete.Clone()
	late.ServedModel = "universal-2"
	if _, err := MergeBillingObservation(complete, late); err == nil {
		t.Fatal("accepted a served model after completion")
	}
}
