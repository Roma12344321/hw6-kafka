package kafkax

import (
	"context"
	"errors"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"hw6-kafka/internal/config"
)

func NewAdmin(bootstrap string) (*kadm.Client, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(bootstrap, ",")...))
	if err != nil {
		return nil, err
	}
	return kadm.NewClient(cl), nil
}

func EnsureStores(ctx context.Context, cfg config.Config) error {
	adm, err := NewAdmin(cfg.Bootstrap)
	if err != nil {
		return err
	}
	defer adm.Close()

	existing, err := adm.ListTopics(ctx)
	if err != nil {
		return err
	}

	for _, topic := range []string{cfg.DedupStore(), cfg.BalancesStore()} {
		if _, ok := existing[topic]; ok {
			continue
		}
		conf := map[string]*string{
			"cleanup.policy":      strptr("compact"),
			"min.insync.replicas": strptr("2"),
		}
		resp, err := adm.CreateTopic(ctx, 6, 3, conf, topic)
		if err != nil {
			return err
		}
		if resp.Err != nil && !errors.Is(resp.Err, kerr.TopicAlreadyExists) {
			return resp.Err
		}
	}
	return nil
}

func strptr(s string) *string { return &s }
