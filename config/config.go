package config

import (
	"fmt"
	"path/filepath"
	"strings"

	"github.com/spf13/viper"
)

type Config struct {
	Collector CollectorConfig `mapstructure:"collector"`
	Server    ServerConfig    `mapstructure:"server"`
}

type CollectorConfig struct {
	CTP         CTPConfig         `mapstructure:"ctp"`
	Symbols     []string          `mapstructure:"symbols"`
	Persistence PersistenceConfig `mapstructure:"persistence"`
	DuckDB      DuckDBConfig      `mapstructure:"duckdb"`
}

type CTPConfig struct {
	FrontAddr string `mapstructure:"front_addr"`
	BrokerID  string `mapstructure:"broker_id"`
	UserID    string `mapstructure:"user_id"`
	Password  string `mapstructure:"password"`
	LibPath   string `mapstructure:"lib_path"`
	FlowPath  string `mapstructure:"flow_path"`
}

type PersistenceConfig struct {
	Enabled bool `mapstructure:"enabled"`
}

type DuckDBConfig struct {
	Path               string `mapstructure:"path"`
	TickRingBufferSize int    `mapstructure:"tick_ring_buffer_size"`
	WriteBatchSize     int    `mapstructure:"write_batch_size"`
	WriteFlushMs       int    `mapstructure:"write_flush_interval_ms"`
}

type ServerConfig struct {
	ListenAddr   string      `mapstructure:"listen_addr"`
	MaxViewWidth int         `mapstructure:"max_view_width"`
	Tier2        Tier2Config `mapstructure:"tier2"`
}

type Tier2Config struct {
	Enabled    bool `mapstructure:"enabled"`
	MaxSymbols int  `mapstructure:"max_symbols"`
}

func setDefaults(v *viper.Viper) {
	v.SetDefault("collector.ctp.front_addr", "tcp://182.254.243.31:40011")
	v.SetDefault("collector.ctp.broker_id", "9999")
	v.SetDefault("collector.ctp.flow_path", "./data/ctp_flow/")
	v.SetDefault("collector.persistence.enabled", true)
	v.SetDefault("collector.duckdb.path", "./data/market.duckdb")
	v.SetDefault("collector.duckdb.tick_ring_buffer_size", 20000)
	v.SetDefault("collector.duckdb.write_batch_size", 100)
	v.SetDefault("collector.duckdb.write_flush_interval_ms", 500)
	v.SetDefault("server.listen_addr", ":7799")
	v.SetDefault("server.max_view_width", 10000)
	v.SetDefault("server.tier2.enabled", true)
	v.SetDefault("server.tier2.max_symbols", 500)
}

// Load reads a config file (toml, json, or yaml) via viper.
// The format is auto-detected from the file extension.
func Load(path string) (*Config, error) {
	v := viper.New()
	setDefaults(v)

	ext := strings.TrimPrefix(filepath.Ext(path), ".")
	if ext == "" {
		ext = "toml"
	}
	v.SetConfigType(ext)
	v.SetConfigFile(path)

	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}

	cfg := &Config{}
	if err := v.Unmarshal(cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}
	return cfg, nil
}
