//go:build noaws

package autoscaler

import (
	"errors"

	"github.com/alephmelo/nagare/internal/config"
)

var ErrAWSUnavailable = errors.New("AWS autoscaler is unavailable in this build")

func newEC2Client(config.AWSProviderConfig) (ec2Client, error) {
	return nil, ErrAWSUnavailable
}
