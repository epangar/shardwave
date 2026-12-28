package protocol

import (
	"encoding/binary"
	"fmt"
	"math"
)

// DType is a tensor's element type.
type DType uint8

// Element types. Values are part of the wire format.
const (
	U8  DType = 1
	I64 DType = 2
	F32 DType = 3
)

const maxDims = 8

// String returns the type name, or "DType(N)" for unknown values.
func (d DType) String() string {
	switch d {
	case U8:
		return "U8"
	case I64:
		return "I64"
	case F32:
		return "F32"
	default:
		return fmt.Sprintf("DType(%d)", uint8(d))
	}
}

// Size returns the bytes per element, or 0 for an unknown type.
func (d DType) Size() int {
	switch d {
	case U8:
		return 1
	case F32:
		return 4
	case I64:
		return 8
	default:
		return 0
	}
}

// Tensor is a dense row-major array. Data is little-endian. On the wire it is
// [u8 dtype][u8 ndim][u32 dim]*ndim[data].
type Tensor struct {
	DType DType
	Shape []int
	Data  []byte
}

// NewU8 returns a one-dimensional U8 tensor holding a copy of v.
func NewU8(v []byte) Tensor {
	return Tensor{DType: U8, Shape: []int{len(v)}, Data: append([]byte(nil), v...)}
}

// NewI64 returns an I64 tensor of the given shape.
func NewI64(v []int64, shape ...int) Tensor {
	b := make([]byte, 0, 8*len(v))
	for _, x := range v {
		b = binary.LittleEndian.AppendUint64(b, uint64(x)) //nolint:gosec // two's complement is the wire format
	}
	return Tensor{DType: I64, Shape: shape, Data: b}
}

// NewF32 returns an F32 tensor of the given shape.
func NewF32(v []float32, shape ...int) Tensor {
	b := make([]byte, 0, 4*len(v))
	for _, x := range v {
		b = binary.LittleEndian.AppendUint32(b, math.Float32bits(x))
	}
	return Tensor{DType: F32, Shape: shape, Data: b}
}

// Int64s returns the elements of an I64 tensor.
func (t Tensor) Int64s() ([]int64, error) {
	if err := t.check(I64); err != nil {
		return nil, err
	}
	v := make([]int64, len(t.Data)/8)
	for i := range v {
		v[i] = int64(binary.LittleEndian.Uint64(t.Data[8*i:])) //nolint:gosec // two's complement is the wire format
	}
	return v, nil
}

// Float32s returns the elements of an F32 tensor.
func (t Tensor) Float32s() ([]float32, error) {
	if err := t.check(F32); err != nil {
		return nil, err
	}
	v := make([]float32, len(t.Data)/4)
	for i := range v {
		v[i] = math.Float32frombits(binary.LittleEndian.Uint32(t.Data[4*i:]))
	}
	return v, nil
}

func (t Tensor) check(want DType) error {
	if t.DType != want {
		return fmt.Errorf("%w: tensor dtype is %v, want %v", ErrMalformed, t.DType, want)
	}
	return t.Validate()
}

// Validate reports whether the dtype is known and Data matches Shape.
func (t Tensor) Validate() error {
	size := t.DType.Size()
	if size == 0 {
		return fmt.Errorf("%w: unknown dtype %d", ErrMalformed, t.DType)
	}
	if len(t.Shape) > maxDims {
		return fmt.Errorf("%w: tensor has %d dims, max %d", ErrMalformed, len(t.Shape), maxDims)
	}
	want := size
	for _, d := range t.Shape {
		// Checked per dimension so the product cannot overflow.
		if d < 0 || d > MaxPayloadSize || want*d > MaxPayloadSize {
			return fmt.Errorf("%w: tensor shape %v is out of range", ErrMalformed, t.Shape)
		}
		want *= d
	}
	if len(t.Data) != want {
		return fmt.Errorf("%w: tensor of shape %v has %d bytes, want %d", ErrMalformed, t.Shape, len(t.Data), want)
	}
	return nil
}

func (t Tensor) append(b []byte) ([]byte, error) {
	if err := t.Validate(); err != nil {
		return nil, err
	}
	b = append(b, byte(t.DType), byte(len(t.Shape))) //nolint:gosec // Validate bounds the dims
	for _, d := range t.Shape {
		b = binary.BigEndian.AppendUint32(b, uint32(d)) //nolint:gosec // Validate bounds the dims
	}
	return append(b, t.Data...), nil
}

// parseTensor consumes all of b. The result aliases b.
func parseTensor(b []byte) (Tensor, error) {
	if len(b) < 2 {
		return Tensor{}, fmt.Errorf("%w: tensor header is truncated", ErrMalformed)
	}
	t := Tensor{DType: DType(b[0])}
	ndim := int(b[1])
	b = b[2:]
	if ndim > maxDims || len(b) < 4*ndim {
		return Tensor{}, fmt.Errorf("%w: tensor shape is truncated or too long", ErrMalformed)
	}
	t.Shape = make([]int, ndim)
	for i := range t.Shape {
		t.Shape[i] = int(binary.BigEndian.Uint32(b[4*i:]))
	}
	t.Data = b[4*ndim:]
	return t, t.Validate()
}
