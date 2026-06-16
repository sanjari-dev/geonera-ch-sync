package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/joho/godotenv"

	"github.com/sanjari-dev/geonera-ch-sync/internal/chclient"
	"github.com/sanjari-dev/geonera-ch-sync/internal/config"
	"github.com/sanjari-dev/geonera-ch-sync/internal/pgclient"
	"github.com/sanjari-dev/geonera-ch-sync/internal/syncer"
)

func main() {
	_ = godotenv.Load()

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pg, err := pgclient.New(ctx, cfg)
	if err != nil {
		log.Fatalf("postgres: %v", err)
	}
	defer pg.Close()

	ch := chclient.New(cfg)

	if err := ch.Init(ctx); err != nil {
		log.Fatalf("clickhouse init: %v", err)
	}

	s := syncer.New(cfg, pg, ch)

	log.Printf("geonera-ch-sync: started — interval=%s batch=%d", cfg.Sync.Interval, cfg.Sync.BatchSize)
	s.Run(ctx)
	log.Println("geonera-ch-sync: stopped")
}
