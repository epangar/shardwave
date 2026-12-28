package protocol_test

import (
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/rrambul/shardwave/internal/protocol"
)

type message interface {
	encoding.BinaryMarshaler
	encoding.BinaryUnmarshaler
}

func fill(n int, b byte) []byte {
	s := make([]byte, n)
	for i := range s {
		s[i] = b
	}
	return s
}

// The Python worker's tests read the same fixtures.
func TestGolden(t *testing.T) {
	raw, err := os.ReadFile("testdata/golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden map[string]string
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}

	session := [16]byte(fill(16, 0xab))
	cases := map[string]struct{ msg, empty message }{
		"execute": {
			&protocol.Execute{
				ID: 7, Session: session, UseCache: true, Pos: 3, Stage: "gpt2/0:6",
				Input: protocol.NewI64([]int64{1, -2}, 1, 2),
			},
			&protocol.Execute{},
		},
		"result":  {&protocol.Result{ID: 7, ComputeNanos: 1500, Output: protocol.NewF32([]float32{1.5, -2}, 2, 1)}, &protocol.Result{}},
		"error":   {&protocol.Error{ID: 7, Code: protocol.CodeCacheMiss, Message: "gone"}, &protocol.Error{}},
		"release": {&protocol.Release{Session: session}, &protocol.Release{}},
		"ready":   {&protocol.Ready{Token: [32]byte(fill(32, 0xcd))}, &protocol.Ready{}},
	}
	if len(golden) != len(cases) {
		t.Errorf("golden.json has %d entries, want %d", len(golden), len(cases))
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			b, err := tc.msg.MarshalBinary()
			if err != nil {
				t.Fatalf("MarshalBinary() error = %v", err)
			}
			if got := hex.EncodeToString(b); got != golden[name] {
				t.Errorf("MarshalBinary() = %s, want %s", got, golden[name])
			}
			if err := tc.empty.UnmarshalBinary(b); err != nil {
				t.Fatalf("UnmarshalBinary() error = %v", err)
			}
			if !reflect.DeepEqual(tc.empty, tc.msg) {
				t.Errorf("round trip = %+v, want %+v", tc.empty, tc.msg)
			}
		})
	}
}

func TestUnmarshalTruncated(t *testing.T) {
	tensor := protocol.NewF32([]float32{1}, 1)
	full := map[string]message{
		"execute": &protocol.Execute{Stage: "s", Input: tensor},
		"result":  &protocol.Result{Output: tensor},
		"release": &protocol.Release{},
		"ready":   &protocol.Ready{},
	}
	for name, msg := range full {
		t.Run(name, func(t *testing.T) {
			b, err := msg.MarshalBinary()
			if err != nil {
				t.Fatal(err)
			}
			for n := range b {
				err := msg.UnmarshalBinary(b[:n])
				if !errors.Is(err, protocol.ErrMalformed) && !errors.Is(err, protocol.ErrBadLength) {
					t.Fatalf("UnmarshalBinary(%d of %d bytes) error = %v", n, len(b), err)
				}
			}
		})
	}
	if err := new(protocol.Error).UnmarshalBinary(fill(8, 0)); !errors.Is(err, protocol.ErrMalformed) {
		t.Errorf("Error.UnmarshalBinary(8 bytes) error = %v, want ErrMalformed", err)
	}
}

func TestMarshalRejectsLongStage(t *testing.T) {
	e := &protocol.Execute{Stage: strings.Repeat("x", 1<<16), Input: protocol.NewU8(nil)}
	if _, err := e.MarshalBinary(); !errors.Is(err, protocol.ErrMalformed) {
		t.Errorf("MarshalBinary() error = %v, want ErrMalformed", err)
	}
}

func TestDTypeString(t *testing.T) {
	tests := []struct {
		dtype protocol.DType
		want  string
	}{
		{protocol.U8, "U8"},
		{protocol.I64, "I64"},
		{protocol.F32, "F32"},
		{protocol.DType(9), "DType(9)"},
	}
	for _, tt := range tests {
		if got := tt.dtype.String(); got != tt.want {
			t.Errorf("DType(%d).String() = %q, want %q", uint8(tt.dtype), got, tt.want)
		}
	}
}

func TestTensorValidate(t *testing.T) {
	cases := map[string]struct {
		tensor protocol.Tensor
		ok     bool
	}{
		"scalar":          {protocol.NewF32([]float32{1}), true},
		"empty":           {protocol.NewU8(nil), true},
		"unknown dtype":   {protocol.Tensor{DType: 9}, false},
		"too many dims":   {protocol.Tensor{DType: protocol.U8, Shape: make([]int, 9)}, false},
		"negative dim":    {protocol.Tensor{DType: protocol.U8, Shape: []int{-1}}, false},
		"product too big": {protocol.Tensor{DType: protocol.F32, Shape: []int{1 << 20, 1 << 20, 1 << 20}}, false},
		"short data":      {protocol.Tensor{DType: protocol.F32, Shape: []int{2}, Data: fill(4, 0)}, false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := tc.tensor.Validate()
			if tc.ok != (err == nil) {
				t.Errorf("Validate() = %v, want ok = %v", err, tc.ok)
			}
			_, err = (&protocol.Result{Output: tc.tensor}).MarshalBinary()
			if tc.ok != (err == nil) {
				t.Errorf("MarshalBinary() error = %v, want ok = %v", err, tc.ok)
			}
		})
	}
}

func TestTensorElements(t *testing.T) {
	ints := protocol.NewI64([]int64{-1, 2}, 2)
	floats := protocol.NewF32([]float32{0.5, -3}, 2)
	if got, err := ints.Int64s(); err != nil || !reflect.DeepEqual(got, []int64{-1, 2}) {
		t.Errorf("Int64s() = %v, %v", got, err)
	}
	if got, err := floats.Float32s(); err != nil || !reflect.DeepEqual(got, []float32{0.5, -3}) {
		t.Errorf("Float32s() = %v, %v", got, err)
	}
	if _, err := floats.Int64s(); !errors.Is(err, protocol.ErrMalformed) || !strings.Contains(err.Error(), "dtype is F32, want I64") {
		t.Errorf("Int64s() on F32 error = %v, want ErrMalformed naming both types", err)
	}
	if _, err := ints.Float32s(); !errors.Is(err, protocol.ErrMalformed) {
		t.Errorf("Float32s() on I64 error = %v, want ErrMalformed", err)
	}
}
