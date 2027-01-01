package foldersync

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The wire bytes, pinned. The Android app never builds these itself -- it
// gets them from this package through the binding -- but two versions of this
// package will meet on a channel, and this is what they must agree on.
func TestFrameGoldenBytesAndRoundTrip(t *testing.T) {
	cases := []struct {
		frame any
		want  string
	}{
		{Hello{Proto: 1, Alias: "labels"}, `{"type":"hello","proto":1,"alias":"labels"}`},
		{HelloReply{OK: true}, `{"type":"hello_reply","ok":true,"speaks":[1]}`},
		{HelloReply{OK: false, Why: WhyNotInSet}, `{"type":"hello_reply","ok":false,"speaks":[1],"why":"requester has no active folder in this set"}`},
		{Want{Path: "a/b.txt", SHA256: digA, Offset: 65536}, `{"type":"want","path":"a/b.txt","sha256":"` + digA + `","offset":65536}`},
		{Begin{Path: "a/b.txt", SHA256: digA, Size: 100000, Offset: 65536}, `{"type":"begin","path":"a/b.txt","sha256":"` + digA + `","size":100000,"offset":65536}`},
		{End{SHA256: digA}, `{"type":"end","sha256":"` + digA + `"}`},
		{Refuse{Path: "a/b.txt", Why: WhyNotCommitted}, `{"type":"refuse","path":"a/b.txt","why":"no committed version with that digest"}`},
	}
	for _, c := range cases {
		got, err := EncodeFrame(c.frame)
		if err != nil {
			t.Fatalf("%T: %v", c.frame, err)
		}
		if string(got) != c.want {
			t.Errorf("%T:\n got  %s\n want %s", c.frame, got, c.want)
		}
		back, err := DecodeFrame(got)
		if err != nil {
			t.Fatalf("%T did not decode: %v", c.frame, err)
		}
		if reflect.TypeOf(back) != reflect.TypeOf(c.frame) {
			t.Errorf("%T decoded as %T", c.frame, back)
		}
	}
	if _, err := EncodeFrame("hello"); err == nil {
		t.Error("a string is not a frame")
	}
}

func TestAHelloInAnotherProtocolIsStillReadable(t *testing.T) {
	frame, err := DecodeFrame([]byte(`{"type":"hello","proto":2,"alias":"labels"}`))
	if !errors.Is(err, ErrUnknownVersion) {
		t.Fatalf("err = %v, want ErrUnknownVersion", err)
	}
	if h, ok := frame.(Hello); !ok || h.Alias != "labels" || h.Proto != 2 {
		t.Fatalf("the hello must come back so it can be answered, got %#v", frame)
	}
}

// A holder resolves the path in a Want against its own folder. Everything
// that could point outside that folder has to die here, before it is a path.
func TestHostileFramesAreRefusedAtDecode(t *testing.T) {
	for name, raw := range map[string]string{
		"parent":          `{"type":"want","path":"../secret","sha256":"` + digA + `","offset":0}`,
		"parent inside":   `{"type":"want","path":"a/../../secret","sha256":"` + digA + `","offset":0}`,
		"absolute":        `{"type":"want","path":"/etc/passwd","sha256":"` + digA + `","offset":0}`,
		"doubled slash":   `{"type":"want","path":"a//b","sha256":"` + digA + `","offset":0}`,
		"dot segment":     `{"type":"want","path":"./a","sha256":"` + digA + `","offset":0}`,
		"NUL":             `{"type":"want","path":"a\u0000b","sha256":"` + digA + `","offset":0}`,
		"not NFC":         `{"type":"want","path":"e\u0301.txt","sha256":"` + digA + `","offset":0}`,
		"empty path":      `{"type":"want","path":"","sha256":"` + digA + `","offset":0}`,
		"short digest":    `{"type":"want","path":"a","sha256":"abc","offset":0}`,
		"negative offset": `{"type":"want","path":"a","sha256":"` + digA + `","offset":-1}`,
		"begin past end":  `{"type":"begin","path":"a","sha256":"` + digA + `","size":10,"offset":11}`,
		"end no digest":   `{"type":"end","sha256":""}`,
		"bad alias":       `{"type":"hello","proto":1,"alias":"../x"}`,
		"unknown type":    `{"type":"delete_everything"}`,
		"no type":         `{"path":"a"}`,
		"not json":        `begin`,
	} {
		if _, err := DecodeFrame([]byte(raw)); err == nil {
			t.Errorf("%s: accepted %s", name, raw)
		}
	}
}
