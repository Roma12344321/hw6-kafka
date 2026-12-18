package proc

import (
	"fmt"

	"hw6-kafka/internal/config"
)

func Describe(cfg config.Config) string {
	return fmt.Sprintf(`Конвейер обработки (группа %s)

  transfers ──> дедупликация ──┬──> %[2]s.duplicates   дубли в исходном виде
                 состояние:      │
                 %[2]s.dedup-    └──> %[2]s.ledger      проводки, ключ = счёт
                 store (compact)        id -сумма, id +сумма

  %[2]s.ledger ──> балансы ────────> %[2]s.balances     баланс строкой на каждое изменение
                 состояние:
                 %[2]s.balances-
                 store (compact)

Партиции: transfers %[3]d, дедупликация по ключу перевода — дубль попадает в ту же
партицию, что и оригинал. Проводки переносятся на ключ счёта, поэтому балансы
считаются отдельным шагом уже после смены ключа.

Состояние: идентификаторы переводов хранятся в %[2]s.dedup-store (значение — время
события), срок хранения %[4]s по времени события, устаревшее удаляется надгробием.
Балансы — %[2]s.balances-store. Оба топика пересоздаются приложением: 6 партиций,
фактор репликации 3, min.insync.replicas = 2, cleanup.policy = compact.

Гарантия %[5]s: %[6]s
`, cfg.Group(), cfg.OutputPrefix, 6, cfg.DedupTTL, cfg.Guarantee, deliveryText(cfg))
}

func deliveryText(cfg config.Config) string {
	if cfg.ExactlyOnce() {
		return "проводки, балансы, надгробия и сдвиги группы фиксируются одной транзакцией " +
			"производителя (exactly_once_v2-семантика), чтение read_committed; транзакционный " +
			"идентификатор transfers-<префикс>-<экземпляр> ограждает остановленный экземпляр."
	}
	return "результаты пишутся с acks=all и только затем фиксируются позиции группы; " +
		"при сбое между записью и фиксацией перевод обрабатывается повторно."
}
