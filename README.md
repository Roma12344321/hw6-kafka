# ДЗ. Kafka — переводы между счетами

Приложение на Go 1.27 (franz-go) поверх стенда из комплекта. Одна группа
`transfers-<префикс>`, дедупликация с TTL, проводки и балансы на changelog-топиках,
гарантия задаётся переменной `GUARANTEE`. Java-заготовки не использовал и удалил.

```sh
make up                    # брокеры
make topics P=eos          # transfers + eos.*
OUTPUT_PREFIX=eos GUARANTEE=exactly_once docker compose --profile app up -d app
make generate              # поставщик, ~3 мин; по ходу docker kill/start hw-transfers-app-1/2
make check P=eos           # C1–C4 → results/eos/
make summary               # эталонные балансы
make clean                 # остановить с удалением данных
```

Структура: `cmd/app` — приложение, `internal/kafkax` — клиенты, топики состояния
и восстановление партиций, `internal/proc` — обработка, `create-topics.sh` —
пересоздание топиков. Внутренние топики `<p>.dedup-store` и `<p>.balances-store`
(6 партиций, RF 3, min.insync.replicas=2, compact) создаёт приложение при старте.

Опыты eos/alos и объяснения — в `REPORT.md`, дампы и логи — в `results/`.
