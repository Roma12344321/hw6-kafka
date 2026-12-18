package kafkax

import (
	"context"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func RestoreStore(ctx context.Context, bootstrap, topic string, partition int32, apply func(key, value []byte)) error {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(bootstrap, ",")...),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {partition: kgo.NewOffset().At(0)},
		}),
	)
	if err != nil {
		return err
	}
	defer cl.Close()

	last := time.Now()
	for time.Since(last) < 700*time.Millisecond {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		pollCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		fetches := cl.PollRecords(pollCtx, 500)
		cancel()
		if err := pollCtx.Err(); err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		recs := fetches.Records()
		if len(recs) > 0 {
			last = time.Now()
		}
		for _, r := range recs {
			apply(r.Key, r.Value)
		}
	}
	return nil
}
