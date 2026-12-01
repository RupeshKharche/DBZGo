package config

import (
	"os"
	"testing"
)

func TestLoad_Defaults(t *testing.T) {
	// Ensure a clean environment (restored after test).
	for _, k := range []string{"PG_HOST", "PG_PORT", "PG_USER", "PG_PASSWORD", "PG_DATABASE"} {
		t.Setenv(k, "")
	}

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.CDC.Host != "127.0.0.1" {
		t.Errorf("Host = %q, want 127.0.0.1", cfg.CDC.Host)
	}
	if cfg.CDC.Port != 5432 {
		t.Errorf("Port = %d, want 5432", cfg.CDC.Port)
	}
	if cfg.CDC.Username != "cdc_user" {
		t.Errorf("Username = %q, want cdc_user", cfg.CDC.Username)
	}
	if cfg.CDC.Database != "cdc_db" {
		t.Errorf("Database = %q, want cdc_db", cfg.CDC.Database)
	}
}

func TestLoad_YAMLFile(t *testing.T) {
	cfg, err := LoadFile("testdata/config.yaml")
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if cfg.CDC.Host != "127.0.0.1" {
		t.Errorf("Host = %q", cfg.CDC.Host)
	}
	if cfg.CDC.Slot.Name != "cdc_slot" {
		t.Errorf("Slot.Name = %q", cfg.CDC.Slot.Name)
	}
	if cfg.CDC.Publication.Name != "cdc_publication" {
		t.Errorf("Publication.Name = %q", cfg.CDC.Publication.Name)
	}
}

func TestLoad_JSONFile(t *testing.T) {
	cfg, err := LoadFile("testdata/config.json")
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if cfg.CDC.Database != "cdc_db" {
		t.Errorf("Database = %q", cfg.CDC.Database)
	}
}

func TestLoadFile_MissingRequired(t *testing.T) {
	// Empty config file -> validation should fail.
	dir := "testdata"
	path := dir + "/empty_tmp.yaml"
	if err := os.WriteFile(path, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Remove(path) }()
	_, err := LoadFile(path)
	if err == nil {
		t.Fatal("expected validation error for empty config")
	}
}

func TestLoad_EnvOverrides(t *testing.T) {
	t.Setenv("PG_HOST", "pg.example.com")
	t.Setenv("PG_USER", "alice")
	t.Setenv("PG_PASSWORD", "secret")
	t.Setenv("PG_DATABASE", "mydb")

	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.CDC.Host != "pg.example.com" {
		t.Errorf("Host = %q, want pg.example.com", cfg.CDC.Host)
	}
	if cfg.CDC.Username != "alice" {
		t.Errorf("Username = %q, want alice", cfg.CDC.Username)
	}
	if cfg.CDC.Password != "secret" {
		t.Errorf("Password = %q, want secret", cfg.CDC.Password)
	}
	if cfg.CDC.Database != "mydb" {
		t.Errorf("Database = %q, want mydb", cfg.CDC.Database)
	}
}
