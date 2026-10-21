package main

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"strings"
)

// VecFile reads vectors by id (= row number) from a big-ann-benchmarks .fbin
// (uint32 n, uint32 d, then n*d float32) or a classic .fvecs (per row: int32 d, d float32)
// file, without loading it into memory.
type VecFile struct {
	f      *os.File
	n, dim int
	header int64 // bytes before row 0
	stride int64 // bytes per row
	skip   int64 // bytes at the start of each row before the floats
}

func OpenVecFile(path string) (*VecFile, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	var hdr [8]byte
	if _, err := f.ReadAt(hdr[:], 0); err != nil {
		f.Close()
		return nil, fmt.Errorf("%s: header: %w", path, err)
	}
	v := &VecFile{f: f}
	switch {
	case strings.HasSuffix(path, ".fbin"):
		v.n, v.dim = int(binary.LittleEndian.Uint32(hdr[:4])), int(binary.LittleEndian.Uint32(hdr[4:]))
		v.header, v.stride = 8, int64(v.dim)*4
		if want := v.header + int64(v.n)*v.stride; st.Size() < want {
			f.Close()
			return nil, fmt.Errorf("%s: %d bytes, header promises %d", path, st.Size(), want)
		}
	case strings.HasSuffix(path, ".fvecs"):
		v.dim = int(binary.LittleEndian.Uint32(hdr[:4]))
		v.stride, v.skip = 4+int64(v.dim)*4, 4
		if v.dim <= 0 || st.Size()%v.stride != 0 {
			f.Close()
			return nil, fmt.Errorf("%s: not an fvecs file (dim %d, size %d)", path, v.dim, st.Size())
		}
		v.n = int(st.Size() / v.stride)
	default:
		f.Close()
		return nil, fmt.Errorf("%s: want a .fbin or .fvecs file", path)
	}
	return v, nil
}

func (v *VecFile) Len() int { return v.n }
func (v *VecFile) Dim() int { return v.dim }

// Range returns rows [start, end) with one read.
func (v *VecFile) Range(start, end int) ([][]float32, error) {
	if start < 0 || end > v.n || start > end {
		return nil, fmt.Errorf("rows [%d, %d) outside [0, %d)", start, end, v.n)
	}
	buf := make([]byte, int64(end-start)*v.stride)
	if _, err := v.f.ReadAt(buf, v.header+int64(start)*v.stride); err != nil {
		return nil, err
	}
	out := make([][]float32, end-start)
	for i := range out {
		row := buf[int64(i)*v.stride+v.skip : int64(i+1)*v.stride]
		vec := make([]float32, v.dim)
		for j := range vec {
			vec[j] = math.Float32frombits(binary.LittleEndian.Uint32(row[4*j:]))
		}
		out[i] = vec
	}
	return out, nil
}

func (v *VecFile) Close() error { return v.f.Close() }
