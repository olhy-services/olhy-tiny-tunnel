package broker

import (
	"fmt"
	"regexp"
	"strings"
)

var (
	namePattern     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,190}$`)
	consumerPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:@-]{0,190}$`)
)

// ValidateTopicName rejects names that could escape the data directory or are
// reserved.
func ValidateTopicName(name string) error {
	if !namePattern.MatchString(name) {
		return fmt.Errorf("%w: topic name must match [a-zA-Z0-9][a-zA-Z0-9._-]{0,190}", ErrInvalid)
	}
	if strings.HasPrefix(name, "__") {
		return fmt.Errorf("%w: topic names starting with __ are reserved", ErrInvalid)
	}
	return nil
}

// ValidateGroupName validates a consumer group identifier.
func ValidateGroupName(name string) error {
	if !namePattern.MatchString(name) {
		return fmt.Errorf("%w: group name must match [a-zA-Z0-9][a-zA-Z0-9._-]{0,190}", ErrInvalid)
	}
	return nil
}

// ValidateConsumerID validates a consumer identifier inside a group.
func ValidateConsumerID(id string) error {
	if !consumerPattern.MatchString(id) {
		return fmt.Errorf("%w: consumer id must match [a-zA-Z0-9][a-zA-Z0-9._:@-]{0,190}", ErrInvalid)
	}
	return nil
}
