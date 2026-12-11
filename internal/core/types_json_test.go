package core

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestLogFilterJSONLayout(t *testing.T) {
	var low, high Address
	low[19], high[0] = 0x01, 0xAB
	var topic Hash
	topic[0], topic[31] = 0xFE, 0x10
	filter := LogFilter{Addresses: []Address{high, low, high}, Topic0: []Hash{topic}}.Normalize()

	got, err := json.Marshal(filter)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"addresses":["0x0000000000000000000000000000000000000001",` +
		`"0xab00000000000000000000000000000000000000"],` +
		`"topic0":["0xfe00000000000000000000000000000000000000000000000000000000000010"]}`
	if string(got) != want {
		t.Fatalf("JSON = %s\nwant   %s", got, want)
	}
	var back LogFilter
	if err := json.Unmarshal(got, &back); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back, filter) {
		t.Fatalf("round trip = %+v, want %+v", back, filter)
	}
	if back.Fingerprint() != filter.Fingerprint() {
		t.Fatal("the fingerprint changed in a round trip")
	}
}
