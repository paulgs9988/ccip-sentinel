package alert

import "testing"

func TestOverdueCountTextUsesSingularGrammar(t *testing.T) {
	t.Parallel()
	tests := []struct {
		count      int
		lowerBound bool
		want       string
	}{
		{count: 1, want: "1 message is overdue"},
		{count: 2, want: "2 messages are overdue"},
		{count: 1, lowerBound: true, want: "at least 1 message is overdue"},
		{count: 2, lowerBound: true, want: "at least 2 messages are overdue"},
	}
	for _, test := range tests {
		if got := overdueCountText(test.count, test.lowerBound); got != test.want {
			t.Errorf("overdueCountText(%d, %t) = %q, want %q",
				test.count, test.lowerBound, got, test.want)
		}
	}
}
