package proc

import (
	"context"
	"errors"
	"log"

	"github.com/twmb/franz-go/pkg/kgo"

	"hw6-kafka/internal/config"
	"hw6-kafka/internal/kafkax"
)

type Proc struct {
	cfg    config.Config
	runner kafkax.Runner

	dedup map[int32]map[string]int64
	bal   map[int32]map[string]int64

	maxTs int64
	swept int64
}

func New(cfg config.Config) *Proc {
	return &Proc{
		cfg:   cfg,
		dedup: make(map[int32]map[string]int64),
		bal:   make(map[int32]map[string]int64),
	}
}

func (p *Proc) Bind(runner kafkax.Runner) {
	p.runner = runner
}

func (p *Proc) OnAssigned(ctx context.Context, _ *kgo.Client, m map[string][]int32) {
	log.Printf("назначены партиции: %v", m)
	for t, ps := range m {
		store, state := p.storeFor(t)
		if store == "" {
			continue
		}
		for _, q := range ps {
			if _, ok := state[q]; ok {
				continue
			}
			m := make(map[string]int64)
			if err := kafkax.RestoreStore(ctx, p.cfg.Bootstrap, store, q, func(k, v []byte) {
				key := string(k)
				if v == nil {
					delete(m, key)
					return
				}
				if n, err := parseFix64(string(v)); err == nil {
					m[key] = n
				}
			}); err != nil {
				log.Fatalf("%s[%d]: не удалось восстановить %s: %v", t, q, store, err)
			}
			state[q] = m
			log.Printf("%s[%d]: восстановил %s, ключей %d", t, q, store, len(m))
		}
	}
}

func (p *Proc) OnRevoked(_ context.Context, _ *kgo.Client, m map[string][]int32) {
	for t, ps := range m {
		_, state := p.storeFor(t)
		if state == nil {
			continue
		}
		for _, q := range ps {
			if _, ok := state[q]; ok {
				log.Printf("%s[%d]: партиция ушла, состояние отбрасываю", t, q)
				delete(state, q)
			}
		}
	}
}

func (p *Proc) storeFor(topic string) (string, map[int32]map[string]int64) {
	switch topic {
	case p.cfg.InputTopic:
		return p.cfg.DedupStore(), p.dedup
	case p.cfg.LedgerTopic():
		return p.cfg.BalancesStore(), p.bal
	}
	return "", nil
}

func (p *Proc) Run(ctx context.Context) {
	for ctx.Err() == nil {
		fetches := p.runner.PollRecords(ctx, 500)
		if fetches.IsClientClosed() {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
				log.Printf("ошибка чтения %s[%d]: %v", topic, partition, err)
			}
		})

		recs := fetches.Records()
		if len(recs) == 0 {
			p.runner.AllowRebalance()
			continue
		}

		err := p.processBatch(ctx, recs)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Fatalf("партия не зафиксирована, перезапускаюсь: %v", err)
		}
		p.runner.AllowRebalance()
	}
}

func (p *Proc) processBatch(ctx context.Context, recs []*kgo.Record) error {
	if err := p.runner.Begin(); err != nil {
		return err
	}

	out := make([]*kgo.Record, 0, len(recs)*3)
	dedupPuts := make(map[int32]map[string]int64)
	dedupDrops := make(map[int32][]string)
	balPuts := make(map[int32]map[string]int64)

	for _, r := range recs {
		switch r.Topic {
		case p.cfg.InputTopic:
			out = append(out, p.handleTransfer(r, dedupPuts)...)
		case p.cfg.LedgerTopic():
			out = append(out, p.handlePosting(r, balPuts)...)
		}
	}

	p.appendSweep(&out, dedupDrops)
	for q, puts := range dedupPuts {
		for id, ts := range puts {
			out = append(out, &kgo.Record{Topic: p.cfg.DedupStore(), Partition: q, Key: []byte(id), Value: formatInt(ts)})
		}
	}
	for q, puts := range balPuts {
		for acc, v := range puts {
			out = append(out, &kgo.Record{Topic: p.cfg.BalancesStore(), Partition: q, Key: []byte(acc), Value: formatInt(v)})
		}
	}

	if len(out) > 0 {
		if err := p.runner.ProduceSync(ctx, out...); err != nil {
			p.runner.Abort(context.Background())
			return err
		}
	}

	committed, err := p.runner.Commit(ctx, recs)
	if err != nil {
		return err
	}
	if !committed {
		log.Printf("транзакция прервана ребалансом, записи будут обработаны повторно")
		return nil
	}

	for q, puts := range dedupPuts {
		for id, ts := range puts {
			p.dedup[q][id] = ts
		}
	}
	for q, ids := range dedupDrops {
		for _, id := range ids {
			delete(p.dedup[q], id)
		}
	}
	for q, puts := range balPuts {
		for acc, v := range puts {
			p.bal[q][acc] = v
		}
	}
	return nil
}
