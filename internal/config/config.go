package config

import (
	"os"
	"strconv"
)

type Config struct {
	Port       int
	Workers    int
	Jobs       int
	ServerMode bool
	DemoMode   bool
	Secret     string
	DBPath     string
	LogLevel   string
}

func Load() Config {
	cfg := Config{
		Port:     8080,
		Workers:  5,
		Jobs:     10000,
		Secret:   "super-secret-key",
		DBPath:   os.Getenv("GOFLOW_DB_PATH"),
		LogLevel: "INFO",
	}

	if v, ok := os.LookupEnv("GOFLOW_PORT"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.Port = n
		}
	}
	if v, ok := os.LookupEnv("GOFLOW_WORKERS"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.Workers = n
		}
	}
	if v, ok := os.LookupEnv("GOFLOW_JOBS"); ok {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.Jobs = n
		}
	}
	if v, ok := os.LookupEnv("GOFLOW_SECRET"); ok && v != "" {
		cfg.Secret = v
	}
	if v, ok := os.LookupEnv("GOFLOW_LOG_LEVEL"); ok && v != "" {
		cfg.LogLevel = v
	}
	if v, ok := os.LookupEnv("GOFLOW_DB_PATH"); ok && v != "" {
		cfg.DBPath = v
	}
	if _, ok := os.LookupEnv("GOFLOW_DEMO"); ok {
		cfg.DemoMode = true
	}
	if _, ok := os.LookupEnv("GOFLOW_SERVER"); ok {
		cfg.ServerMode = true
	}
	return cfg
}
