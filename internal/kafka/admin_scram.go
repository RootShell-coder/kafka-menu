package kafka

import (
	"fmt"
	"sort"
	"strings"

	"github.com/IBM/sarama"
)

func (a saramaAdmin) ListSCRAMCredentials() ([]SCRAMCredential, error) {
	results, err := a.admin.DescribeUserScramCredentials(nil)
	if err != nil {
		return nil, err
	}

	credentials := make([]SCRAMCredential, 0)
	for _, result := range results {
		if result == nil {
			continue
		}
		errorMessage := scramResultErrorMessage(result)
		if len(result.CredentialInfos) == 0 {
			credentials = append(credentials, SCRAMCredential{
				User:         result.User,
				Mechanism:    "-",
				Iterations:   0,
				ErrorMessage: errorMessage,
			})
			continue
		}
		for _, info := range result.CredentialInfos {
			if info == nil {
				continue
			}
			credentials = append(credentials, SCRAMCredential{
				User:         result.User,
				Mechanism:    info.Mechanism.String(),
				Iterations:   info.Iterations,
				ErrorMessage: errorMessage,
			})
		}
	}
	sort.Slice(credentials, func(i, j int) bool {
		if credentials[i].User != credentials[j].User {
			return credentials[i].User < credentials[j].User
		}
		return credentials[i].Mechanism < credentials[j].Mechanism
	})
	return credentials, nil
}

func (a saramaAdmin) UpsertSCRAMCredential(request UpsertSCRAMCredentialRequest) error {
	mechanism, err := saramaSCRAMMechanism(request.Mechanism)
	if err != nil {
		return err
	}
	results, err := a.admin.UpsertUserScramCredentials([]sarama.AlterUserScramCredentialsUpsert{{
		Name:       request.User,
		Mechanism:  mechanism,
		Iterations: request.Iterations,
		Password:   request.Password,
	}})
	return scramAlterError(results, err)
}

func (a saramaAdmin) DeleteSCRAMCredential(request DeleteSCRAMCredentialRequest) error {
	mechanism, err := saramaSCRAMMechanism(request.Mechanism)
	if err != nil {
		return err
	}
	results, err := a.admin.DeleteUserScramCredentials([]sarama.AlterUserScramCredentialsDelete{{
		Name:      request.User,
		Mechanism: mechanism,
	}})
	return scramAlterError(results, err)
}

func saramaSCRAMMechanism(value string) (sarama.ScramMechanismType, error) {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case SASLMechanismSCRAMSHA256:
		return sarama.SCRAM_MECHANISM_SHA_256, nil
	case SASLMechanismSCRAMSHA512:
		return sarama.SCRAM_MECHANISM_SHA_512, nil
	default:
		return sarama.SCRAM_MECHANISM_UNKNOWN, fmt.Errorf("unsupported SCRAM mechanism %q", value)
	}
}

func scramAlterError(results []*sarama.AlterUserScramCredentialsResult, err error) error {
	if err != nil {
		return err
	}
	for _, result := range results {
		if result == nil || result.ErrorCode == sarama.ErrNoError {
			continue
		}
		if result.ErrorMessage != nil && strings.TrimSpace(*result.ErrorMessage) != "" {
			return fmt.Errorf("alter SCRAM credential for %s: %s", result.User, *result.ErrorMessage)
		}
		return fmt.Errorf("alter SCRAM credential for %s: %w", result.User, result.ErrorCode)
	}
	return nil
}

func scramResultErrorMessage(result *sarama.DescribeUserScramCredentialsResult) string {
	if result == nil || result.ErrorCode == sarama.ErrNoError {
		return ""
	}
	if result.ErrorMessage != nil && strings.TrimSpace(*result.ErrorMessage) != "" {
		return *result.ErrorMessage
	}
	return result.ErrorCode.Error()
}
