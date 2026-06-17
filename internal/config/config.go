package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	PG   PGConfig
	CH   CHConfig
	R2   R2Config
	Sync SyncConfig
}

type PGConfig struct {
	DSN string
}

type CHConfig struct {
	Addr     string // host:port for HTTP API (default port 8123)
	Database string
	Username string
	Password string
}

type R2Config struct {
	Endpoint  string // https://{account_id}.r2.cloudflarestorage.com
	Bucket    string
	AccessKey string
	SecretKey string
}

type SyncConfig struct {
	Interval  time.Duration
	BatchSize int
}

func Load() (*Config, error) {
	cfg := &Config{
		PG: PGConfig{
			DSN: require("PG_DSN"),
		},
		CH: CHConfig{
			Addr:     getOr("CH_ADDR", "localhost:8123"),
			Database: getOr("CH_DATABASE", "geonera"),
			Username: getOr("CH_USERNAME", "default"),
			Password: os.Getenv("CH_PASSWORD"),
		},
		R2: R2Config{
			Endpoint:  require("R2_ENDPOINT"),
			Bucket:    require("R2_BUCKET"),
			AccessKey: require("R2_ACCESS_KEY"),
			SecretKey: require("R2_SECRET_KEY"),
		},
		Sync: SyncConfig{
			Interval:  parseDuration(getOr("SYNC_INTERVAL", "1m")),
			BatchSize: parseInt(getOr("SYNC_BATCH_SIZE", "200")),
		},
	}
	return cfg, nil
}

func require(key string) string {
	v := os.Getenv(key)
	if v == "" {
		panic(fmt.Sprintf("required env %s is not set", key))
	}
	return v
}

func getOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func parseDuration(s string) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil {
		return 5 * time.Minute
	}
	return d
}

func parseInt(s string) int {
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 200
	}
	return n
}
