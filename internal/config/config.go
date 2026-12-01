// Package config provides application configuration loading and validation.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	kafkacfg "github.com/Trendyol/go-pq-cdc-kafka/config"
	cdcconfig "github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"gopkg.in/yaml.v2"
)

// AppConfig wraps the library CDC config and Kafka settings.
type AppConfig struct {
	CDC        cdcconfig.Config
	Kafka      kafkacfg.Kafka
	HealthPort int
}

// ToKafkaConnector builds the kafka library's connector config.
func (a AppConfig) ToKafkaConnector() kafkacfg.Connector {
	return kafkacfg.Connector{CDC: a.CDC, Kafka: a.Kafka}
}

// Load reads configuration from path if non-empty (YAML or JSON by extension);
// otherwise environment variables with sensible defaults are used.
func Load(path string) (AppConfig, error) {
	if path != "" {
		return LoadFile(path)
	}
	return loadFromEnv()
}

// fileConfig is the on-disk representation: CDC fields at top level (matching
// the library's own format) plus optional kafka and healthPort sections.
type fileConfig struct {
	CDC        cdcconfig.Config `yaml:",inline"`
	Kafka      kafkacfg.Kafka   `yaml:"kafka" json:"kafka"`
	HealthPort int              `yaml:"healthPort" json:"healthPort"`
}

// LoadFile reads an AppConfig from a YAML or JSON file.
func LoadFile(path string) (AppConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return AppConfig{}, fmt.Errorf("read config: %w", err)
	}

	var fc fileConfig
	lower := strings.ToLower(path)
	switch {
	case strings.HasSuffix(lower, ".json"):
		if err := json.Unmarshal(data, &fc.CDC); err != nil {
			return AppConfig{}, fmt.Errorf("parse json config: %w", err)
		}
		// Load optional kafka/healthPort sections (extra keys ignored by the CDC unmarshal above).
		var overlay struct {
			Kafka      kafkacfg.Kafka `json:"kafka"`
			HealthPort int            `json:"healthPort"`
		}
		if err := json.Unmarshal(data, &overlay); err != nil {
			return AppConfig{}, fmt.Errorf("parse json config: %w", err)
		}
		fc.Kafka = overlay.Kafka
		fc.HealthPort = overlay.HealthPort
	case strings.HasSuffix(lower, ".yml"), strings.HasSuffix(lower, ".yaml"):
		if err := yaml.Unmarshal(data, &fc); err != nil {
			return AppConfig{}, fmt.Errorf("parse yaml config: %w", err)
		}
	default:
		return AppConfig{}, fmt.Errorf("unsupported config extension: %s", path)
	}

	cfg := AppConfig{CDC: fc.CDC, Kafka: fc.Kafka, HealthPort: fc.HealthPort}
	cfg.CDC.SetDefault()
	if cfg.HealthPort == 0 {
		cfg.HealthPort = 8082
	}
	if cfg.HealthPort < 1 || cfg.HealthPort > 65535 {
		return AppConfig{}, fmt.Errorf("invalid healthPort: %d", cfg.HealthPort)
	}
	if err := cfg.CDC.Validate(); err != nil {
		return AppConfig{}, fmt.Errorf("invalid config: %w", err)
	}
	return cfg, nil
}

// loadFromEnv builds an AppConfig from environment variables with sensible defaults.
func loadFromEnv() (AppConfig, error) {
	var cfg AppConfig
	cfg.CDC.SetDefault()

	// Phase 3 defaults so a prototype runs against a PG with a `users` table.
	if cfg.CDC.Publication.Name == "" {
		cfg.CDC.Publication.Name = "cdc_publication"
		cfg.CDC.Publication.CreateIfNotExists = true
		cfg.CDC.Publication.Operations = publication.Operations{
			publication.OperationInsert,
			publication.OperationUpdate,
			publication.OperationDelete,
			publication.OperationTruncate,
		}
		cfg.CDC.Publication.Tables = publication.Tables{{
			Name:            "users",
			Schema:          "public",
			ReplicaIdentity: publication.ReplicaIdentityFull,
		}}
	}
	if cfg.CDC.Slot.Name == "" {
		cfg.CDC.Slot.Name = "cdc_slot"
		cfg.CDC.Slot.CreateIfNotExists = true
		cfg.CDC.Slot.ProtoVersion = 2
	}

	if h := os.Getenv("PG_HOST"); h != "" {
		cfg.CDC.Host = h
	} else if cfg.CDC.Host == "" {
		cfg.CDC.Host = "127.0.0.1"
	}
	if cfg.CDC.Port == 0 {
		cfg.CDC.Port = 5432
	}
	if u := os.Getenv("PG_USER"); u != "" {
		cfg.CDC.Username = u
	} else if cfg.CDC.Username == "" {
		cfg.CDC.Username = "cdc_user"
	}
	if p := os.Getenv("PG_PASSWORD"); p != "" {
		cfg.CDC.Password = p
	} else if cfg.CDC.Password == "" {
		cfg.CDC.Password = "cdc_pass"
	}
	if d := os.Getenv("PG_DATABASE"); d != "" {
		cfg.CDC.Database = d
	} else if cfg.CDC.Database == "" {
		cfg.CDC.Database = "cdc_db"
	}

	// Kafka (Phase 4): enable only if brokers are provided.
	if b := os.Getenv("KAFKA_BROKERS"); b != "" {
		for _, broker := range strings.Split(b, ",") {
			if trimmed := strings.TrimSpace(broker); trimmed != "" {
				cfg.Kafka.Brokers = append(cfg.Kafka.Brokers, trimmed)
			}
		}
		cfg.Kafka.ProducerBatchSize = 100
		cfg.Kafka.RequiredAcks = 1
	}
	if cfg.HealthPort == 0 {
		cfg.HealthPort = 8082
	}
	if cfg.HealthPort < 1 || cfg.HealthPort > 65535 {
		return AppConfig{}, fmt.Errorf("invalid healthPort: %d", cfg.HealthPort)
	}
	if err := cfg.CDC.Validate(); err != nil {
		return AppConfig{}, fmt.Errorf("invalid config: %w", err)
	}
	return cfg, nil
}
