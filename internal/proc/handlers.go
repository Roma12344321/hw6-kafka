package proc

import (
	"log"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

func (p *Proc) handleTransfer(r *kgo.Record, puts map[int32]map[string]int64) []*kgo.Record {
	id := string(r.Key)
	st := p.dedup[r.Partition]
	if st == nil {
		log.Fatalf("transfers[%d]: состояние не восстановлено", r.Partition)
	}
	seen, ok := puts[r.Partition][id]
	if !ok {
		seen, ok = st[id]
	}
	if ok && r.Timestamp.UnixMilli()-seen <= p.cfg.DedupTTL.Milliseconds() {
		return []*kgo.Record{{Topic: p.cfg.DuplicatesTopic(), Key: r.Key, Value: r.Value}}
	}

	f := strings.Fields(string(r.Value))
	if len(f) != 3 {
		log.Printf("перевод %s не по формату: %q", id, r.Value)
		return nil
	}
	amount, err := strconv.ParseInt(f[2], 10, 64)
	if err != nil || amount <= 0 {
		log.Printf("перевод %s: некорректная сумма %q", id, f[2])
		return nil
	}
	if r.Timestamp.UnixMilli() > p.maxTs {
		p.maxTs = r.Timestamp.UnixMilli()
	}
	if puts[r.Partition] == nil {
		puts[r.Partition] = make(map[string]int64)
	}
	puts[r.Partition][id] = r.Timestamp.UnixMilli()

	return []*kgo.Record{
		{Topic: p.cfg.LedgerTopic(), Key: []byte(f[0]), Value: []byte(id + " -" + f[2])},
		{Topic: p.cfg.LedgerTopic(), Key: []byte(f[1]), Value: []byte(id + " +" + f[2])},
	}
}

func (p *Proc) handlePosting(r *kgo.Record, puts map[int32]map[string]int64) []*kgo.Record {
	account := string(r.Key)
	ledgerName := p.cfg.LedgerTopic()
	f := strings.Fields(string(r.Value))
	if len(f) != 2 {
		log.Printf("проводка %s не по формату: %q", account, r.Value)
		return nil
	}
	delta, err := strconv.ParseInt(f[1], 10, 64)
	if err != nil {
		log.Printf("проводка %s: некорректная сумма %q", account, f[1])
		return nil
	}
	st := p.bal[r.Partition]
	if st == nil {
		log.Fatalf("%s[%d]: состояние не восстановлено", ledgerName, r.Partition)
	}
	next := st[account]
	if cur, ok := puts[r.Partition][account]; ok {
		next = cur
	}
	next += delta
	if puts[r.Partition] == nil {
		puts[r.Partition] = make(map[string]int64)
	}
	puts[r.Partition][account] = next

	return []*kgo.Record{{Topic: p.cfg.BalancesTopic(), Key: []byte(account), Value: formatInt(next)}}
}

func (p *Proc) appendSweep(out *[]*kgo.Record, drops map[int32][]string) {
	if p.maxTs == 0 || p.maxTs-p.swept < 30_000 {
		return
	}
	p.swept = p.maxTs
	limit := p.maxTs - p.cfg.DedupTTL.Milliseconds()
	for q, st := range p.dedup {
		for id, ts := range st {
			if ts < limit {
				drops[q] = append(drops[q], id)
				*out = append(*out, &kgo.Record{Topic: p.cfg.DedupStore(), Partition: q, Key: []byte(id)})
			}
		}
	}
}

func formatInt(v int64) []byte {
	return []byte(strconv.FormatInt(v, 10))
}

func parseFix64(s string) (int64, error) {
	return strconv.ParseInt(s, 10, 64)
}
