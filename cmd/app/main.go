package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os/signal"
	"syscall"

	"hw6-kafka/internal/config"
	"hw6-kafka/internal/kafkax"
	"hw6-kafka/internal/proc"
)

func main() {
	describe := flag.Bool("describe", false, "описание конвейера обработки")
	flag.Parse()

	cfg := config.FromEnv()

	if *describe {
		fmt.Print(proc.Describe(cfg))
		return
	}

	log.Printf("запуск: bootstrap=%s input=%s prefix=%s guarantee=%s ttl=%s group=%s",
		cfg.Bootstrap, cfg.InputTopic, cfg.OutputPrefix, cfg.Guarantee, cfg.DedupTTL, cfg.Group())

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := kafkax.EnsureStores(ctx, cfg); err != nil {
		log.Fatal(err)
	}

	p := proc.New(cfg)
	runner, err := kafkax.NewRunner(cfg, p.OnAssigned, p.OnRevoked)
	if err != nil {
		log.Fatal(err)
	}
	defer runner.Close()

	p.Bind(runner)
	p.Run(ctx)
}
