package gocroaring

import (
	"errors"
	"math/rand"
	"testing"
)

// randomBitmaps returns two bitmaps with a mix of container types, some keys in
// common and some keys in only one of them. The base is added to all the values.
func randomBitmaps(rng *rand.Rand, base uint64) (*Bitmap64, *Bitmap64) {
	answer := [2]*Bitmap64{New64(), New64()}
	for _, rb := range answer {
		for key := uint64(0); key < 6; key++ {
			start := base + key<<16
			if key >= 4 {
				start += key << 33 // far away, for the 64-bit bitmaps
			}
			switch rng.Intn(6) {
			case 0: // no container
			case 1: // full container
				rb.AddRange(start, start+1<<16)
			case 2: // runs
				for i := 0; i < 20; i++ {
					first := start + uint64(rng.Intn(60000))
					rb.AddRange(first, first+uint64(rng.Intn(3000)))
				}
			case 3: // bitset
				for i := 0; i < 20000; i++ {
					rb.Add(start + uint64(rng.Intn(1<<16)))
				}
			default: // array
				for i := rng.Intn(4000); i >= 0; i-- {
					rb.Add(start + uint64(rng.Intn(1<<16)))
				}
			}
		}
		if rng.Intn(2) == 0 {
			rb.RunOptimize()
		}
	}
	return answer[0], answer[1]
}

// to32 keeps the low 32 bits of the values.
func to32(rb *Bitmap64) *Bitmap {
	answer := New()
	for _, x := range rb.ToArray() {
		answer.Add(uint32(x))
	}
	answer.RunOptimize()
	return answer
}

func TestFromBuffer(t *testing.T) {
	operations := []struct {
		name       string
		direct     func(rb, x *Bitmap)
		fromBuffer func(rb *Bitmap, b []byte) (int64, error)
	}{
		{"Or", (*Bitmap).Or, (*Bitmap).OrFromBuffer},
		{"And", (*Bitmap).And, (*Bitmap).AndFromBuffer},
		{"AndNot", (*Bitmap).AndNot, (*Bitmap).AndNotFromBuffer},
		{"Xor", (*Bitmap).Xor, (*Bitmap).XorFromBuffer},
	}
	rng := rand.New(rand.NewSource(1234))
	for trial := 0; trial < 60; trial++ {
		a, b := randomBitmaps(rng, 0)
		x, y := to32(a), to32(b)
		if trial == 0 {
			x.Clear()
		} else if trial == 1 {
			y.Clear()
		}
		serialized := y.ToBytes()
		// The address may be odd and the buffer may be too long.
		buffer := append(append(make([]byte, trial%2), serialized...), 1, 2, 3)[trial%2:]
		for _, op := range operations {
			expected := x.Clone()
			op.direct(expected, y)
			got := x.Clone()
			n, err := op.fromBuffer(got, buffer)
			if err != nil || n != int64(len(serialized)) {
				t.Fatalf("%s: read %d bytes out of %d, error %v", op.name, n, len(serialized), err)
			}
			if !got.Equals(expected) {
				t.Fatalf("%s: wrong result in trial %d", op.name, trial)
			}
			if err := got.InternalValidate(); err != nil {
				t.Fatalf("%s: %v", op.name, err)
			}
			got = x.Clone()
			for _, bad := range [][]byte{nil, {}, serialized[:rng.Intn(len(serialized))]} {
				n, err := op.fromBuffer(got, bad)
				if n != 0 || !(errors.Is(err, ErrDeserialize) || errors.Is(err, ErrEmptyBuffer)) {
					t.Fatalf("%s: expected an error, read %d bytes, error %v", op.name, n, err)
				}
				if !got.Equals(x) {
					t.Fatalf("%s: a truncated buffer changed the bitmap", op.name)
				}
			}
			corrupted := append([]byte(nil), serialized...)
			for i := 0; i < 3; i++ {
				corrupted[rng.Intn(len(corrupted))] ^= 1 << rng.Intn(8)
			}
			reference, referenceErr := ReadValidated(corrupted)
			_, err = op.fromBuffer(got, corrupted)
			if (err == nil) != (referenceErr == nil) {
				t.Fatalf("%s: got error %v, ReadValidated gives %v", op.name, err, referenceErr)
			}
			expected = x.Clone()
			if referenceErr == nil {
				op.direct(expected, reference)
			}
			if !got.Equals(expected) {
				t.Fatalf("%s: wrong result with a corrupted buffer", op.name)
			}
		}
	}
}

func TestFromBuffer64(t *testing.T) {
	operations := []struct {
		name       string
		direct     func(rb, x *Bitmap64)
		fromBuffer func(rb *Bitmap64, b []byte) (int64, error)
	}{
		{"Or", (*Bitmap64).Or, (*Bitmap64).OrFromBuffer},
		{"And", (*Bitmap64).And, (*Bitmap64).AndFromBuffer},
		{"AndNot", (*Bitmap64).AndNot, (*Bitmap64).AndNotFromBuffer},
		{"Xor", (*Bitmap64).Xor, (*Bitmap64).XorFromBuffer},
	}
	rng := rand.New(rand.NewSource(1234))
	for trial := 0; trial < 60; trial++ {
		x, y := randomBitmaps(rng, uint64(trial%3)<<40)
		if trial == 0 {
			x.Clear()
		} else if trial == 1 {
			y.Clear()
		}
		serialized := y.ToBytes()
		// The address may be odd and the buffer may be too long.
		buffer := append(append(make([]byte, trial%2), serialized...), 1, 2, 3)[trial%2:]
		for _, op := range operations {
			expected := x.Clone()
			op.direct(expected, y)
			got := x.Clone()
			n, err := op.fromBuffer(got, buffer)
			if err != nil || n != int64(len(serialized)) {
				t.Fatalf("%s: read %d bytes out of %d, error %v", op.name, n, len(serialized), err)
			}
			if !got.Equals(expected) {
				t.Fatalf("%s: wrong result in trial %d", op.name, trial)
			}
			if err := got.InternalValidate(); err != nil {
				t.Fatalf("%s: %v", op.name, err)
			}
			got = x.Clone()
			for _, bad := range [][]byte{nil, {}, serialized[:rng.Intn(len(serialized))]} {
				n, err := op.fromBuffer(got, bad)
				if n != 0 || !(errors.Is(err, ErrDeserialize) || errors.Is(err, ErrEmptyBuffer)) {
					t.Fatalf("%s: expected an error, read %d bytes, error %v", op.name, n, err)
				}
				if !got.Equals(x) {
					t.Fatalf("%s: a truncated buffer changed the bitmap", op.name)
				}
			}
			corrupted := append([]byte(nil), serialized...)
			for i := 0; i < 3; i++ {
				corrupted[rng.Intn(len(corrupted))] ^= 1 << rng.Intn(8)
			}
			reference, referenceErr := ReadValidated64(corrupted)
			_, err = op.fromBuffer(got, corrupted)
			if (err == nil) != (referenceErr == nil) {
				t.Fatalf("%s: got error %v, ReadValidated64 gives %v", op.name, err, referenceErr)
			}
			expected = x.Clone()
			if referenceErr == nil {
				op.direct(expected, reference)
			}
			if !got.Equals(expected) {
				t.Fatalf("%s: wrong result with a corrupted buffer", op.name)
			}
		}
	}
}

func TestFromDenseBitset(t *testing.T) {
	rng := rand.New(rand.NewSource(1234))
	for trial := 0; trial < 20; trial++ {
		a, _ := randomBitmaps(rng, 0)
		rb := to32(a)
		if trial == 0 {
			rb.Clear()
		}
		words, err := rb.ToDenseBitset()
		if err != nil {
			t.Fatal(err)
		}
		got, err := FromDenseBitset(words)
		if err != nil {
			t.Fatal(err)
		}
		if !got.Equals(rb) {
			t.Fatalf("wrong result in trial %d", trial)
		}
		if err := got.InternalValidate(); err != nil {
			t.Fatal(err)
		}
	}
	got, err := FromDenseBitset(nil)
	if err != nil || !got.IsEmpty() {
		t.Errorf("expected an empty bitmap, error %v", err)
	}
	words := make([]uint64, 1<<26+1)
	words[1<<26-1] = 1 << 63
	got, err = FromDenseBitset(words)
	if err != nil || got.Cardinality() != 1 || got.Maximum() != 1<<32-1 {
		t.Errorf("expected the value 1<<32 - 1, error %v", err)
	}
	words[1<<26] = 1
	if _, err = FromDenseBitset(words); err == nil {
		t.Error("expected an error since the bit 1<<32 is set")
	}
}
