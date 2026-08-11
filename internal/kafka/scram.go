package kafka

import (
	"fmt"

	"github.com/xdg-go/scram"
)

type xdgSCRAMClient struct {
	hash         scram.HashGeneratorFcn
	conversation *scram.ClientConversation
}

func newSCRAMClientGenerator(mechanism string) (func() SCRAMClient, error) {
	var hash scram.HashGeneratorFcn
	switch mechanism {
	case SASLMechanismSCRAMSHA256:
		hash = scram.SHA256
	case SASLMechanismSCRAMSHA512:
		hash = scram.SHA512
	default:
		return nil, fmt.Errorf("unsupported SCRAM mechanism %s", mechanism)
	}

	return func() SCRAMClient {
		return &xdgSCRAMClient{hash: hash}
	}, nil
}

type SCRAMClient interface {
	Begin(username, password, authzID string) error
	Step(challenge string) (string, error)
	Done() bool
}

func (c *xdgSCRAMClient) Begin(username, password, authzID string) error {
	client, err := c.hash.NewClient(username, password, authzID)
	if err != nil {
		return err
	}
	c.conversation = client.NewConversation()
	return nil
}

func (c *xdgSCRAMClient) Step(challenge string) (string, error) {
	if c.conversation == nil {
		return "", fmt.Errorf("SCRAM conversation was not started")
	}
	return c.conversation.Step(challenge)
}

func (c *xdgSCRAMClient) Done() bool {
	return c.conversation != nil && c.conversation.Done()
}
