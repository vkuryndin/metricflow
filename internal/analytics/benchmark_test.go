package analytics

import (
	"encoding/json"
	"testing"
)

var resultSink Result
var bytesSink []byte
var stateSink State

func filled() State {
	var s State
	for i := 0; i < 51; i++ {
		s.Append(event(float64(i%50+20), 1000+float64(i)))
	}
	return s
}
func BenchmarkAppend(b *testing.B) {
	s := filled()
	e := event(45, 1000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Append(e)
	}
	stateSink = s
}
func BenchmarkLatest(b *testing.B) {
	s := filled()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resultSink, _ = s.Latest("iot-1")
	}
}
func BenchmarkEncode(b *testing.B) {
	s := filled()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bytesSink = s.Encode()
	}
}
func BenchmarkDecode(b *testing.B) {
	s := filled()
	raw := s.Encode()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stateSink, _ = Decode(raw)
	}
}
func BenchmarkAnalyzeAndSerialize(b *testing.B) {
	s := filled()
	e := event(45, 1000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Append(e)
		r, _ := s.Latest("iot-1")
		bytesSink, _ = json.Marshal(r)
	}
}
