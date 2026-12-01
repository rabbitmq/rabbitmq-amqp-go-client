package rabbitmqamqp

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

type Version struct {
	Major int
	Minor int
	Patch int
}

func (v Version) Compare(other Version) int {
	if v.Major != other.Major {
		return v.Major - other.Major
	}
	if v.Minor != other.Minor {
		return v.Minor - other.Minor
	}
	return v.Patch - other.Patch
}

// featuresAvailable is a struct that holds the information about the features available in the RabbitMQ server based on its version and product type.
type featuresAvailable struct {
	is4OrMore  bool
	is41OrMore bool
	is42rMore  bool
	is43rMore  bool
	is44rMore  bool
	isRabbitMQ bool
	isTanzu    bool
}

// isDeferralTokenSupported reports whether deferral tokens (x-opt-deferral-token,
// DeliveryContext.Defer) are supported: RabbitMQ 4.4 or later, on quorum queues.
func (f *featuresAvailable) isDeferralTokenSupported() bool {
	return f != nil && f.is44rMore
}

func newFeaturesAvailable() *featuresAvailable {
	return &featuresAvailable{}
}

func (f *featuresAvailable) ParseProperties(properties map[string]any) error {
	if properties["version"] == nil {
		return fmt.Errorf("missing version property")
	}

	versionStr, ok := properties["version"].(string)
	if !ok {
		return fmt.Errorf("version property must be a string, got %T", properties["version"])
	}

	version := extractVersion(versionStr)
	if version == "" {
		return fmt.Errorf("invalid version format: %s", versionStr)
	}

	f.is4OrMore = isVersionGreaterOrEqual(version, "4.0.0")
	f.is41OrMore = isVersionGreaterOrEqual(version, "4.1.0")
	f.is42rMore = isVersionGreaterOrEqual(version, "4.2.0")
	f.is43rMore = isVersionGreaterOrEqual(version, "4.3.0")
	f.is44rMore = isVersionGreaterOrEqual(version, "4.4.0")

	productStr, ok := properties["product"].(string)
	if !ok {
		// Non-standard AMQP server: degrade gracefully instead of panicking.
		f.isRabbitMQ = false
		f.isTanzu = false
		return nil
	}

	f.isRabbitMQ = strings.EqualFold(productStr, "RabbitMQ")
	f.isTanzu = isTanzu(versionStr)
	return nil
}

func extractVersion(fullVersion string) string {
	pattern := `(\d+\.\d+\.\d+)`
	regex := regexp.MustCompile(pattern)
	match := regex.FindStringSubmatch(fullVersion)

	if len(match) > 1 {
		return match[1]
	}
	return ""
}

func parseVersion(version string) (Version, error) {
	parts := strings.Split(version, ".")
	if len(parts) != 3 {
		return Version{}, fmt.Errorf("invalid version format: %s", version)
	}

	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return Version{}, fmt.Errorf("invalid major version: %s", parts[0])
	}

	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return Version{}, fmt.Errorf("invalid minor version: %s", parts[1])
	}

	patch, err := strconv.Atoi(parts[2])
	if err != nil {
		return Version{}, fmt.Errorf("invalid patch version: %s", parts[2])
	}

	return Version{Major: major, Minor: minor, Patch: patch}, nil
}

func isVersionGreaterOrEqual(version, target string) bool {
	v1, err := parseVersion(version)
	if err != nil {
		return false
	}

	v2, err := parseVersion(target)
	if err != nil {
		return false
	}
	return v1.Compare(v2) >= 0
}

func isTanzu(version string) bool {
	return strings.Contains(version, "tanzu+rabbitmq")
}
