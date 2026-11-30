package quality

import (
	"reflect"
	"testing"
)

func TestQuality(t *testing.T) {
	rs, e := Suite()
	if e != nil {
		t.Fatal(e)
	}
	for _, r := range rs {
		t.Logf("%s seed=%d prediction=%.3f accuracy=%.3f recall=%.3f FPR=%.3f TP=%d FP=%d", r.Scenario, r.Seed, r.PredictionBoth, r.Accuracy, r.Recall, r.FPR, r.TP, r.FP)
		if !r.Passed || r.TP+r.FN == 0 || r.TP+r.TN+r.FP+r.FN != r.Evaluated {
			t.Error(r)
		}
	}
}
func TestReproducible(t *testing.T) {
	a, _ := Evaluate("steady", 42, 1000)
	b, _ := Evaluate("steady", 42, 1000)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("not reproducible")
	}
	if _, e := Evaluate("bad", 1, 500); e == nil {
		t.Fatal("bad scenario")
	}
	if _, e := Evaluate("steady", 1, 10); e == nil {
		t.Fatal("too short")
	}
}
