package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"

	"github.com/yutiansut/alpha-market-service/config"
	"github.com/yutiansut/alpha-market-service/pkg/collector"
	"github.com/yutiansut/alpha-market-service/pkg/logger"
	"github.com/yutiansut/alpha-market-service/pkg/server"
	"github.com/yutiansut/alpha-market-service/pkg/storage"
)

func main() {
	cfgPath := flag.String("config", "config/example.toml", "path to config file")
	logLevel := flag.String("log-level", "info", "log level: debug, info, warn, error")
	flag.Parse()

	logger.Init(*logLevel)
	defer logger.Sync()
	log := logger.L

	log.Info("alpha-market-service starting")

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	log.Infof("config loaded: %d symbols, persistence=%v, listen=%s",
		len(cfg.Collector.Symbols), cfg.Collector.Persistence.Enabled, cfg.Server.ListenAddr)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	readonly := !cfg.Collector.Persistence.Enabled
	store, err := storage.NewDuckDBStore(cfg.Collector.DuckDB.Path, readonly)
	if err != nil {
		log.Fatalf("init duckdb: %v", err)
	}
	defer store.Close()
	log.Infof("DuckDB initialized at %s (readonly=%v)", cfg.Collector.DuckDB.Path, readonly)

	store.StartCheckpointer(5 * time.Minute)

	var ringBufs *storage.TickRingBufferManager
	if cfg.Collector.Persistence.Enabled {
		ringBufs = storage.NewTickRingBufferManager(cfg.Collector.DuckDB.TickRingBufferSize)
	}

	coll := collector.New(&cfg.Collector, store, ringBufs)
	coll.SetEventHandler(collector.CTPEventHandler{
		OnConnected: func() {
			log.Info("CTP connected, sending login request")
			if err := coll.Login(); err != nil {
				log.Errorf("CTP login failed: %v", err)
			}
		},
		OnDisconnected: func(reason int) {
			log.Warnf("CTP disconnected, reason=0x%x, will auto-reconnect", reason)
		},
		OnLoginSuccess: func(tradingDay string) {
			log.Infof("CTP login success, tradingDay=%s, subscribing configured symbols", tradingDay)
			if err := coll.SubscribeConfigured(); err != nil {
				log.Errorf("subscribe configured symbols failed: %v", err)
			}
		},
		OnLoginFailed: func(errorID int, errorMsg string) {
			log.Errorf("CTP login failed: [%d] %s", errorID, errorMsg)
		},
	})
	if err := coll.Start(ctx); err != nil {
		log.Warnf("collector start: %v (CTP connection pending)", err)
	}
	log.Info("Collector started")

	srv := server.NewServer(&cfg.Server, coll, store, ringBufs)
	if err := srv.Start(ctx); err != nil {
		log.Fatalf("start server: %v", err)
	}
	log.Info("Server started")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh
	log.Infof("received signal %v, shutting down", sig)

	srv.Stop()
	log.Info("Server stopped")

	coll.Stop()
	log.Info("Collector stopped")

	log.Info("alpha-market-service stopped")
}
