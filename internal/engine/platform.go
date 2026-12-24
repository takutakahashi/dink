package engine

import (
	"encoding/json"
	"runtime"
	"sort"
	"strings"
)

// Platform is a normalized OCI/Docker platform. dink records it on images and
// containers so a tag that exists for several architectures can be resolved
// deterministically and so Pod scheduling can be constrained to the selected
// variant.
type Platform struct {
	OS           string `json:"os,omitempty"`
	Architecture string `json:"architecture,omitempty"`
	Variant      string `json:"variant,omitempty"`
}

// normalized lowercases every component and treats an arm64 image without an
// explicit variant as v8, which is the OCI default for that architecture.
func (p Platform) normalized() Platform {
	p.OS = strings.ToLower(strings.TrimSpace(p.OS))
	p.Architecture = strings.ToLower(strings.TrimSpace(p.Architecture))
	p.Variant = strings.ToLower(strings.TrimSpace(p.Variant))
	if p.OS == "" && p.Architecture == "" {
		return Platform{}
	}
	if p.Architecture == "arm64" && p.Variant == "" {
		p.Variant = "v8"
	}
	return p
}

// IsZero reports whether no platform was requested or recorded.
func (p Platform) IsZero() bool {
	p = p.normalized()
	return p.OS == "" && p.Architecture == ""
}

// String returns the canonical os/architecture[/variant] spelling.
func (p Platform) String() string {
	p = p.normalized()
	parts := make([]string, 0, 3)
	if p.OS != "" {
		parts = append(parts, p.OS)
	}
	if p.Architecture != "" {
		parts = append(parts, p.Architecture)
	}
	if p.Variant != "" {
		parts = append(parts, p.Variant)
	}
	return strings.Join(parts, "/")
}

// platformFromString parses a stored canonical platform string. Invalid or
// empty values degrade to the zero platform so old records remain readable.
func platformFromString(value string) Platform {
	return parsePlatformParts(strings.Split(strings.TrimSpace(value), "/"))
}

func parsePlatformParts(parts []string) Platform {
	if len(parts) == 0 || (len(parts) == 1 && strings.TrimSpace(parts[0]) == "") {
		return Platform{}
	}
	if len(parts) < 2 || len(parts) > 3 {
		return Platform{}
	}
	p := Platform{OS: parts[0], Architecture: parts[1]}
	if len(parts) == 3 {
		p.Variant = parts[2]
	}
	p = p.normalized()
	if p.OS == "" || p.Architecture == "" {
		return Platform{}
	}
	return p
}

// parsePlatformQuery accepts both representations the Docker CLI uses:
//   - the "os/architecture[/variant]" query value sent by images/create and
//     containers/create;
//   - the JSON object {"os":...,"architecture":...,"variant":...} sent by
//     image inspect --platform.
//
// An empty value means "no explicit platform".
func parsePlatformQuery(value string) (Platform, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return Platform{}, nil
	}
	if strings.HasPrefix(value, "{") {
		var raw struct {
			OS           string `json:"os"`
			Architecture string `json:"architecture"`
			Variant      string `json:"variant"`
		}
		if err := json.Unmarshal([]byte(value), &raw); err != nil {
			return Platform{}, fail(400, "invalid platform specification")
		}
		p := Platform{OS: raw.OS, Architecture: raw.Architecture, Variant: raw.Variant}.normalized()
		if p.OS == "" || p.Architecture == "" {
			return Platform{}, fail(400, "platform must name an operating system and architecture")
		}
		if !validPlatform(p) {
			return Platform{}, fail(400, "invalid platform specification")
		}
		return p, nil
	}
	p := parsePlatformParts(strings.Split(value, "/"))
	if p.IsZero() {
		return Platform{}, fail(400, "platform must be os/architecture[/variant]")
	}
	if !validPlatform(p) {
		return Platform{}, fail(400, "invalid platform specification")
	}
	return p, nil
}

func validPlatform(p Platform) bool {
	for _, part := range []string{p.OS, p.Architecture, p.Variant} {
		if part == "" {
			continue
		}
		for _, r := range part {
			switch {
			case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			default:
				return false
			}
		}
	}
	return true
}

// runtimePlatform is the platform preference used when a caller does not name
// one explicitly.
func runtimePlatform() Platform {
	return Platform{OS: runtime.GOOS, Architecture: runtime.GOARCH}.normalized()
}

// imagePlatform returns the recorded platform of an image.
func imagePlatform(image ImageRecord) Platform {
	return Platform{OS: image.OS, Architecture: image.Architecture, Variant: image.Variant}.normalized()
}

// containerPlatform returns the platform recorded for a container, falling
// back to the runtime platform when an older record has none.
func containerPlatform(c ContainerRecord) Platform {
	if p := platformFromString(c.Platform); !p.IsZero() {
		return p
	}
	return Platform{}
}

func samePlatform(a, b Platform) bool {
	return a.normalized() == b.normalized()
}

// samePlatformArchitecture compares only OS and architecture. It is used to
// reject shared-network Pod membership when a joiner would need a different
// node architecture than the Pod owner. Unknown (empty) values are accepted so
// records created before platform tracking still work.
func samePlatformArchitecture(a, b string) bool {
	pa, pb := platformFromString(a), platformFromString(b)
	if pa.IsZero() || pb.IsZero() {
		return true
	}
	return pa.OS == pb.OS && pa.Architecture == pb.Architecture
}

// sortImagesByRecency orders candidate images deterministically, newest first.
func sortImagesByRecency(images []ImageRecord) {
	sort.SliceStable(images, func(i, j int) bool {
		if !images[i].Created.Equal(images[j].Created) {
			return images[i].Created.After(images[j].Created)
		}
		return images[i].ID < images[j].ID
	})
}
