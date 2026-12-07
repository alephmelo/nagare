//go:build !noaws

package autoscaler

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	ec2types "github.com/aws/aws-sdk-go-v2/service/ec2/types"

	"github.com/alephmelo/nagare/internal/config"
)

func newEC2Client(cfg config.AWSProviderConfig) (ec2Client, error) {
	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.Region),
	}
	if cfg.Profile != "" {
		opts = append(opts, awsconfig.WithSharedConfigProfile(cfg.Profile))
	}

	sdkCfg, err := awsconfig.LoadDefaultConfig(context.Background(), opts...)
	if err != nil {
		return nil, fmt.Errorf("aws provider: load SDK config: %w", err)
	}

	svc := ec2.NewFromConfig(sdkCfg)
	return &ec2RealClient{svc: svc}, nil
}

// ── Real AWS SDK v2 client ────────────────────────────────────────────────────

// ec2RealClient implements ec2Client using the AWS SDK v2 EC2 service.
type ec2RealClient struct {
	svc *ec2.Client
}

// RunInstances starts one EC2 instance and returns its EC2 instance ID.
func (c *ec2RealClient) RunInstances(ctx context.Context, req ec2RunRequest) (string, error) {
	input := &ec2.RunInstancesInput{
		MinCount:         aws.Int32(1),
		MaxCount:         aws.Int32(1),
		ImageId:          aws.String(req.ImageID),
		InstanceType:     ec2types.InstanceType(req.InstanceType),
		SubnetId:         aws.String(req.SubnetID),
		UserData:         aws.String(req.UserData),
		SecurityGroupIds: []string{req.SecurityGroupID},
	}
	if req.KeyName != "" {
		input.KeyName = aws.String(req.KeyName)
	}
	if req.IAMInstanceProfile != "" {
		profile := &ec2types.IamInstanceProfileSpecification{}
		if strings.HasPrefix(req.IAMInstanceProfile, "arn:") {
			profile.Arn = aws.String(req.IAMInstanceProfile)
		} else {
			profile.Name = aws.String(req.IAMInstanceProfile)
		}
		input.IamInstanceProfile = profile
	}
	if len(req.Tags) > 0 {
		tags := make([]ec2types.Tag, 0, len(req.Tags))
		for k, v := range req.Tags {
			tags = append(tags, ec2types.Tag{Key: aws.String(k), Value: aws.String(v)})
		}
		input.TagSpecifications = []ec2types.TagSpecification{
			{ResourceType: ec2types.ResourceTypeInstance, Tags: tags},
		}
	}

	out, err := c.svc.RunInstances(ctx, input)
	if err != nil {
		return "", fmt.Errorf("RunInstances: %w", err)
	}
	if len(out.Instances) == 0 {
		return "", fmt.Errorf("RunInstances: no instances returned")
	}
	return aws.ToString(out.Instances[0].InstanceId), nil
}

// TerminateInstances terminates the given EC2 instances.
func (c *ec2RealClient) TerminateInstances(ctx context.Context, instanceIDs []string) error {
	_, err := c.svc.TerminateInstances(ctx, &ec2.TerminateInstancesInput{
		InstanceIds: instanceIDs,
	})
	if err != nil {
		var apiErr interface {
			error
			ErrorCode() string
		}
		if errors.As(err, &apiErr) && apiErr.ErrorCode() == "InvalidInstanceID.NotFound" {
			return nil
		}
		return fmt.Errorf("TerminateInstances: %w", err)
	}
	return nil
}

// DescribeInstances lists instances matching the given tag filters.
func (c *ec2RealClient) DescribeInstances(ctx context.Context, tagFilters map[string]string) ([]ec2InstanceInfo, error) {
	filters := make([]ec2types.Filter, 0, len(tagFilters))
	for k, v := range tagFilters {
		filters = append(filters, ec2types.Filter{
			Name:   aws.String("tag:" + k),
			Values: []string{v},
		})
	}

	paginator := ec2.NewDescribeInstancesPaginator(c.svc, &ec2.DescribeInstancesInput{Filters: filters}, func(options *ec2.DescribeInstancesPaginatorOptions) {
		options.StopOnDuplicateToken = true
	})
	var result []ec2InstanceInfo
	for paginator.HasMorePages() {
		out, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("DescribeInstances: %w", err)
		}
		for _, reservation := range out.Reservations {
			for _, inst := range reservation.Instances {
				tags := make(map[string]string, len(inst.Tags))
				for _, tag := range inst.Tags {
					tags[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
				}
				state := ""
				if inst.State != nil {
					state = string(inst.State.Name)
				}
				result = append(result, ec2InstanceInfo{InstanceID: aws.ToString(inst.InstanceId), Tags: tags, State: state})
			}
		}
	}
	return result, nil
}
