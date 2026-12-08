// Cron parsing tests verify large steps terminate without overflowing the field index.
package cron

import (
	"strconv"
	"testing"
)

func TestLargeStepDoesNotOverflow(t *testing.T) {
	maxInt := int(^uint(0) >> 1)
	for _, raw := range []string{"1-59/" + strconv.Itoa(maxInt) + " * * * *", "*/" + strconv.Itoa(maxInt) + " * * * *", "59/" + strconv.Itoa(maxInt) + " * * * *"} {
		expr, err := Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		count := 0
		for _, set := range expr.Minute {
			if set {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("%s selected %d minutes", raw, count)
		}
	}
	if _, err := Parse("*/0 * * * *"); err == nil {
		t.Fatal("zero step accepted")
	}
}
