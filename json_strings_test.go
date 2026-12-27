package dalgo2athena

import "testing"

func TestJSONUnicodeBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, wire string
		valid      bool
	}{
		{"invalid UTF-8", "\xff", false},
		{"trailing escape", `"bad\`, false},
		{"short hex", `"\u12"`, false},
		{"bad hex", `"\ugggg"`, false},
		{"unpaired low", `"\udc00"`, false},
		{"two high", `"\ud800\ud800"`, false},
		{"pair", `"\ud83d\ude80"`, true},
		{"escaped backslash", `"\\ud800"`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := validJSONStrings([]byte(tc.wire)); got != tc.valid {
				t.Errorf("validJSONStrings(%q) = %v", tc.wire, got)
			}
		})
	}
}
