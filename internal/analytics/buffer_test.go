package analytics

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestEncodeIntoReuse(t *testing.T) {
	buf := bytes.Repeat([]byte{0xff}, MaxEncodedSize)
	first := &buf[0]
	var s State
	for i := 0; i < 170; i++ {
		s.Append(event(float64(i%100), float64(i)))
		buf = s.EncodeInto(buf)
		if &buf[0] != first || !bytes.Equal(buf, s.Encode()) {
			t.Fatalf("step %d: unexpected buffer or encoding", i)
		}
		got, err := Decode(buf)
		if err != nil || got != s {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	// A shorter state overwrites the used bytes and excludes the previous tail.
	var small State
	small.Append(event(2, 3))
	buf = small.EncodeInto(buf)
	got, err := Decode(buf)
	if err != nil || got != small || len(buf) != 35 || &buf[0] != first {
		t.Fatalf("short state: %v %d", err, len(buf))
	}
	grown := s.EncodeInto(make([]byte, 1))
	if !bytes.Equal(grown, s.Encode()) {
		t.Fatal("insufficient capacity")
	}
}

func TestResultStatisticsOwnership(t *testing.T) {
	s := filled()
	first, err := s.Latest("a")
	if err != nil {
		t.Fatal(err)
	}
	before, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 120; i++ {
		s.Append(event(float64(i%100), float64(i)))
		if _, err := s.Latest("a"); err != nil {
			t.Fatal(err)
		}
	}
	after, err := json.Marshal(first)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("a later result modified an earlier result", err)
	}
}

func BenchmarkEncodeInto(b *testing.B) {
	s := filled()
	buf := make([]byte, 0, MaxEncodedSize)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf = s.EncodeInto(buf)
	}
	bytesSink = buf
}
