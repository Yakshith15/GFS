package metadata

import (
	"errors"
	"slices"
	"testing"
)

func TestValidatePath(t *testing.T) {
	valid := []string{"/a", "/a.txt", "/a/b.txt", "/a/b/c", "/...", "/a b"}
	for _, p := range valid {
		if err := validatePath(p); err != nil {
			t.Errorf("validatePath(%q) = %v, want nil", p, err)
		}
	}

	invalid := []string{"", "a", "a/b", "/", "/a/", "/a//b", "//a", "/./a", "/a/.", "/a/../b", "/.."}
	for _, p := range invalid {
		if err := validatePath(p); !errors.Is(err, ErrInvalidPath) {
			t.Errorf("validatePath(%q) = %v, want ErrInvalidPath", p, err)
		}
	}
}

func TestNormalizeIndexes(t *testing.T) {
	tests := []struct {
		name    string
		in      []uint64
		max     uint64
		want    []uint64
		wantErr error
	}{
		{name: "empty", in: nil, max: 50, want: []uint64{}},
		{name: "sorted unchanged", in: []uint64{0, 1, 2}, max: 50, want: []uint64{0, 1, 2}},
		{name: "dedupe and sort", in: []uint64{3, 1, 3, 0, 1}, max: 50, want: []uint64{0, 1, 3}},
		{name: "last valid index", in: []uint64{49}, max: 50, want: []uint64{49}},
		{name: "at limit", in: []uint64{50}, max: 50, wantErr: ErrInvalidIndex},
		{name: "one over limit rejects all", in: []uint64{1, 2, 1 << 40}, max: 50, wantErr: ErrInvalidIndex},
		{name: "underflowed value", in: []uint64{^uint64(0)}, max: 50, wantErr: ErrInvalidIndex},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeIndexes(tc.in, tc.max)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr == nil && !slices.Equal(got, tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
