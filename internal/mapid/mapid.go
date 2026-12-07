// Package mapid translates between public map-child names and stored generations.
package mapid

import (
	"fmt"
	"strconv"
	"strings"
)

// SplitChild recognizes the numeric suffix of a public map-child name.
func SplitChild(id string) (parent string, ok bool) {
	open := strings.LastIndexByte(id, '[')
	if open <= 0 || !strings.HasSuffix(id, "]") {
		return "", false
	}
	if _, err := strconv.ParseUint(id[open+1:len(id)-1], 10, 64); err != nil {
		return "", false
	}
	return id[:open], true
}

// Split parses a stored identity, defaulting to generation one.
func Split(id string) (publicID string, generation int) {
	last := strings.LastIndex(id, "@g")
	if last < 0 {
		return id, 1
	}
	base, suffix := id[:last], id[last+2:]

	value, err := strconv.Atoi(suffix)
	if err != nil || value < 2 || strconv.Itoa(value) != suffix {
		return id, 1
	}
	if _, ok := SplitChild(base); !ok {
		return id, 1
	}
	return base, value
}

func Public(id string) string {
	name, _ := Split(id)
	return name
}

func Generation(id string) int {
	_, generation := Split(id)
	return generation
}

func WithGeneration(publicID string, generation int) string {
	if generation <= 1 {
		return publicID
	}
	return fmt.Sprintf("%s@g%d", publicID, generation)
}
