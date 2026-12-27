//go:build integration

package reliability_test

import (
	"context"
	"testing"

	"github.com/paulgs9988/ccip-sentinel/internal/ccip/synth"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
	"github.com/paulgs9988/ccip-sentinel/test/integration/harness"
)

func TestClosingAssertionComparisonsRejectEachWrongRecord(t *testing.T) {
	h, model := preparedHistory(t, 7001)
	defer stopProcess(t, h)
	ctx, cancel := context.WithTimeout(context.Background(), reliabilityDeadline)
	defer cancel()
	expected, canonical, err := model.expectations()
	if err != nil {
		t.Fatal(err)
	}
	rawRows, err := loadRawRows(ctx, h.DB)
	if err != nil {
		t.Fatal(err)
	}
	eventRows, err := loadEventRows(ctx, h.DB)
	if err != nil {
		t.Fatal(err)
	}
	summaries, err := listEveryMessage(ctx, h.URL(""))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("missing raw log", func(t *testing.T) {
		err := compareRawRowValues(model.events, canonical, rawRows[1:])
		if !errorContains(err, "raw log", "missing") {
			t.Fatalf("error = %v, want missing raw log", err)
		}
	})
	t.Run("extra canonical raw log", func(t *testing.T) {
		extra := rawRows[0]
		extra.log.BlockHash[0] ^= 0xff
		extra.canonical = true
		err := compareRawRowValues(model.events, canonical, append(append([]rawRow{}, rawRows...), extra))
		if !errorContains(err, "extra raw log", "canonical=true") {
			t.Fatalf("error = %v, want extra canonical raw log", err)
		}
	})
	t.Run("wrong raw log canonical flag", func(t *testing.T) {
		wrong := append([]rawRow{}, rawRows...)
		wrong[0].canonical = !wrong[0].canonical
		err := compareRawRowValues(model.events, canonical, wrong)
		if !errorContains(err, "raw log", "canonical=") {
			t.Fatalf("error = %v, want canonical flag mismatch", err)
		}
	})
	t.Run("duplicated event row", func(t *testing.T) {
		duplicated := append(append([]eventRow{}, eventRows...), eventRows[0])
		err := compareEventRowValues(expected, duplicated)
		if !errorContains(err, "event row", "stored more than once") {
			t.Fatalf("error = %v, want duplicated event row", err)
		}
	})
	t.Run("missing event row", func(t *testing.T) {
		err := compareEventRowValues(expected, eventRows[1:])
		if !errorContains(err, "event row", "missing") {
			t.Fatalf("error = %v, want missing event row", err)
		}
	})
	t.Run("wrong summary state", func(t *testing.T) {
		wrong := cloneSummaries(summaries)
		for id, summary := range wrong {
			summary.State = "committed"
			wrong[id] = summary
			break
		}
		err := compareSummaries(expected, wrong)
		if !errorContains(err, "summary", "state:committed") {
			t.Fatalf("error = %v, want wrong summary state", err)
		}
	})
	t.Run("wrong timeline status", func(t *testing.T) {
		for id, want := range expected {
			var detail apiDetail
			if err := getJSON(ctx, h.URL("/api/v1/messages/"+id), &detail); err != nil {
				t.Fatal(err)
			}
			for i := range detail.Timeline {
				if detail.Timeline[i].Ref != nil {
					detail.Timeline[i].Status = "pending"
					break
				}
			}
			err := compareDetail(want, detail)
			if !errorContains(err, "timeline", "differs") {
				t.Fatalf("error = %v, want timeline mismatch", err)
			}
			break
		}
	})
}

func cloneSummaries(values map[string]apiSummary) map[string]apiSummary {
	result := make(map[string]apiSummary, len(values))
	for key, value := range values {
		result[key] = value
	}
	return result
}

func preparedHistory(t *testing.T, seed uint64) (*harness.Harness, *scriptModel) {
	t.Helper()
	h := harness.NewVersion(t, core.Version16)
	model := newScriptModel(h)
	history, err := synth.GenerateHistory(seed, historyConfig(h, core.Version16, true, true))
	if err != nil {
		t.Fatalf("generate history: %v", err)
	}
	model.mineBlock(h.Source, "send", history.Send)
	model.finalizeHead(h.Source)
	model.mineBlock(h.Destination, "commit", *history.Commit)
	model.mineBlock(h.Destination, "failure", history.Executions[0])
	model.mineBlock(h.Destination, "success", history.Executions[1])
	model.finalizeHead(h.Destination)
	startAndReady(t, h)
	requireClosingAssertion(t, h, model)
	return h, model
}
