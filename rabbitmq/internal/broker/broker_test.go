package broker

import "testing"

func TestMessage(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "hello"},
		{[]string{""}, "hello"},
		{[]string{"pack", "order..."}, "pack order..."},
	} {
		if got := Message(tc.args, "hello"); got != tc.want {
			t.Errorf("Message(%q) = %q, want %q", tc.args, got, tc.want)
		}
	}
}
