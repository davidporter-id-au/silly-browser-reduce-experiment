package config

import (
	"fmt"
	"os"
)

type Config struct {
	Addr             string
	DataDir          string
	StaticDir        string // directory to serve frontend from; empty disables static serving
	DefaultChunkSize int64  // default rows per chunk when partitioning files
}

func Load() *Config {
	return &Config{
		Addr:             getEnv("ADDR", ":8080"),
		DataDir:          getEnv("DATA_DIR", "./data"),
		StaticDir:        getEnv("STATIC_DIR", ""),
		DefaultChunkSize: getEnvInt("DEFAULT_CHUNK_SIZE", 5_000_000),
	}
}

func getEnvInt(key string, fallback int64) int64 {
	v, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	var n int64
	if _, err := fmt.Sscanf(v, "%d", &n); err != nil || n <= 0 {
		return fallback
	}
	return n
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return fallback
}
