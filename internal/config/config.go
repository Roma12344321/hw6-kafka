package config

import (
	"fmt"
	"os"
	"time"
)

type Config struct {
	Bootstrap    string
	InputTopic   string
	OutputPrefix string
	Guarantee    string
	DedupTTL     time.Duration
}

func FromEnv() Config {
	c := Config{
		Bootstrap:    getenv("BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
		InputTopic:   getenv("INPUT_TOPIC", "transfers"),
		OutputPrefix: os.Getenv("OUTPUT_PREFIX"),
		Guarantee:    getenv("GUARANTEE", "exactly_once"),
	}
	if c.OutputPrefix == "" {
		fatal("не задана переменная окружения OUTPUT_PREFIX")
	}
	if c.Guarantee != "exactly_once" && c.Guarantee != "at_least_once" {
		fatal("GUARANTEE должна быть exactly_once или at_least_once, получено: " + c.Guarantee)
	}
	ttl, err := time.ParseDuration(getenv("DEDUP_TTL", "5m"))
	if err != nil || ttl <= 0 {
		fatal("некорректный DEDUP_TTL")
	}
	c.DedupTTL = ttl
	return c
}

func (c Config) LedgerTopic() string     { return c.OutputPrefix + ".ledger" }
func (c Config) BalancesTopic() string   { return c.OutputPrefix + ".balances" }
func (c Config) DuplicatesTopic() string { return c.OutputPrefix + ".duplicates" }
func (c Config) DedupStore() string      { return c.OutputPrefix + ".dedup-store" }
func (c Config) BalancesStore() string   { return c.OutputPrefix + ".balances-store" }
func (c Config) Group() string           { return "transfers-" + c.OutputPrefix }
func (c Config) ExactlyOnce() bool       { return c.Guarantee == "exactly_once" }

func getenv(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, msg)
	os.Exit(2)
}
