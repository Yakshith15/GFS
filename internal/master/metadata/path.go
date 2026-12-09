package metadata

import (
	"errors"
	"strings"
)

var ErrInvalidPath = errors.New("invalid path")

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
