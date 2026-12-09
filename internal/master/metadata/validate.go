package metadata

import (
	"errors"
	"slices"
	"strings"
)

const maxChunksPerFile = 50

var ErrInvalidPath = errors.New("invalid path")
var ErrInvalidIndex = errors.New("invalid chunk index")

func validatePath(filePath string) error {
	if !strings.HasPrefix(filePath, "/") {
		return ErrInvalidPath
	}
	for segment := range strings.SplitSeq(filePath[1:], "/") {
		if segment == "" || segment == "." || segment == ".." {
			return ErrInvalidPath
		}
	}
	return nil
}

func normalizeIndexes(indexes []uint64) ([]uint64, error) {
	seen := make(map[uint64]struct{}, len(indexes))
	out := make([]uint64, 0, len(indexes))
	for _, idx := range indexes {
		if idx >= maxChunksPerFile {
			return nil, ErrInvalidIndex
		}
		if _, dup := seen[idx]; dup {
			continue
		}
		seen[idx] = struct{}{}
		out = append(out, idx)
	}
	slices.Sort(out)
	return out, nil
}
