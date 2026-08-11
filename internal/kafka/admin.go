package kafka

import (
	"github.com/IBM/sarama"
)

type saramaAdmin struct {
	admin            sarama.ClusterAdmin
	client           sarama.Client
	featureTransport clusterFeatureTransport
}

type saramaProducer struct {
	producer sarama.SyncProducer
}

type saramaMessageReader struct {
	client   sarama.Client
	consumer sarama.Consumer
}

type messageReadWindow struct {
	startOffset int64
	targetCount int
}

func (a saramaAdmin) Close() error {
	err := a.admin.Close()
	if a.client != nil {
		if closeErr := a.client.Close(); err == nil {
			err = closeErr
		}
	}
	return err
}
