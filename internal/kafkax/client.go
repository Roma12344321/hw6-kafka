package kafkax

import (
	"context"
	"os"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"hw6-kafka/internal/config"
)

type Runner interface {
	PollRecords(ctx context.Context, n int) kgo.Fetches
	Begin() error
	ProduceSync(ctx context.Context, recs ...*kgo.Record) error
	Commit(ctx context.Context, recs []*kgo.Record) (bool, error)
	Abort(ctx context.Context)
	AllowRebalance()
	Close()
}

func NewRunner(cfg config.Config, onAssigned, onRevoked func(context.Context, *kgo.Client, map[string][]int32)) (Runner, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(cfg.Bootstrap, ",")...),
		kgo.ClientID(cfg.Group()),
		kgo.ConsumerGroup(cfg.Group()),
		kgo.ConsumeTopics(cfg.InputTopic, cfg.LedgerTopic()),
		kgo.DisableAutoCommit(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(45 * time.Second),
		kgo.OnPartitionsAssigned(onAssigned),
		kgo.OnPartitionsRevoked(onRevoked),
	}
	if cfg.ExactlyOnce() {
		host, err := os.Hostname()
		if err != nil {
			host = "local"
		}
		s, err := kgo.NewGroupTransactSession(append(opts,
			kgo.TransactionalID(cfg.Group()+"-"+host),
			kgo.TransactionTimeout(60*time.Second),
		)...)
		if err != nil {
			return nil, err
		}
		return &txSession{s: s}, nil
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &plainRunner{cl: cl}, nil
}

type txSession struct {
	s *kgo.GroupTransactSession
}

func (t *txSession) PollRecords(ctx context.Context, n int) kgo.Fetches {
	return t.s.PollRecords(ctx, n)
}

func (t *txSession) Begin() error {
	return t.s.Begin()
}

func (t *txSession) ProduceSync(ctx context.Context, recs ...*kgo.Record) error {
	return t.s.ProduceSync(ctx, recs...).FirstErr()
}

func (t *txSession) Commit(ctx context.Context, _ []*kgo.Record) (bool, error) {
	return t.s.End(ctx, kgo.TryCommit)
}

func (t *txSession) Abort(ctx context.Context) {
	_, _ = t.s.End(ctx, kgo.TryAbort)
}

func (t *txSession) AllowRebalance() {
	t.s.AllowRebalance()
}

func (t *txSession) Close() {
	t.s.Close()
}

type plainRunner struct {
	cl *kgo.Client
}

func (p *plainRunner) PollRecords(ctx context.Context, n int) kgo.Fetches {
	return p.cl.PollRecords(ctx, n)
}

func (p *plainRunner) Begin() error {
	return nil
}

func (p *plainRunner) ProduceSync(ctx context.Context, recs ...*kgo.Record) error {
	return p.cl.ProduceSync(ctx, recs...).FirstErr()
}

func (p *plainRunner) Commit(ctx context.Context, recs []*kgo.Record) (bool, error) {
	return true, p.cl.CommitRecords(ctx, recs...)
}

func (p *plainRunner) Abort(ctx context.Context) {}

func (p *plainRunner) AllowRebalance() {
	p.cl.AllowRebalance()
}

func (p *plainRunner) Close() {
	p.cl.Close()
}
