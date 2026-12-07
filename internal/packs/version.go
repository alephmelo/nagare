package packs

import (
	"fmt"
	"regexp"
	"strings"
)

var versionPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$`)

type semanticVersion struct {
	components [3]string
	prerelease bool
}

func parseVersion(text string) (semanticVersion, error) {
	parts := versionPattern.FindStringSubmatch(strings.TrimPrefix(text, "v"))
	if parts == nil {
		return semanticVersion{}, fmt.Errorf("%q is not a semantic version", text)
	}
	for _, id := range strings.Split(parts[4], ".") {
		if len(id) > 1 && id[0] == '0' && strings.Trim(id, "0123456789") == "" {
			return semanticVersion{}, fmt.Errorf("%q has a numeric prerelease identifier with a leading zero", text)
		}
	}
	return semanticVersion{components: [3]string{parts[1], parts[2], parts[3]}, prerelease: parts[4] != ""}, nil
}

// Compatibility records how the engine version compares with the pack minimum.
type Compatibility struct {
	Status         string `json:"status"`
	NagareVersion  string `json:"nagare_version"`
	MinimumVersion string `json:"minimum_version"`
}

func compatibility(current, minimum string) (Compatibility, error) {
	if current == "" {
		current = "dev"
	}
	result := Compatibility{NagareVersion: current, MinimumVersion: minimum, Status: "unresolved"}
	want, err := parseVersion(minimum)
	if err != nil {
		return result, fmt.Errorf("invalid minimum Nagare version: %w", err)
	}
	if current == "dev" {
		return result, nil
	}
	got, err := parseVersion(current)
	if err != nil {
		return result, fmt.Errorf("invalid Nagare version: %w", err)
	}
	result.Status = "incompatible"
	if got.atLeast(want) {
		result.Status = "compatible"
	}
	return result, nil
}

// Minimum engine versions are releases. A prerelease of the same version
// precedes that release. Build metadata never contributes to precedence.
func (v semanticVersion) atLeast(minimum semanticVersion) bool {
	for i, have := range v.components {
		want := minimum.components[i]
		if len(have) != len(want) {
			return len(have) > len(want)
		}
		if have != want {
			return have > want
		}
	}
	return !v.prerelease
}
