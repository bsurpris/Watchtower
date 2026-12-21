// Package auth maps API keys to tenants. Keys are never stored: the config holds
// their SHA-256 hashes.
package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

// Tenant is one customer and its rate limit.
type Tenant struct {
	ID            string
	SamplesPerSec float64
	Burst         int
}

// HashKey returns the hex SHA-256 of an API key, which is what tenants.yaml
// holds in place of the key.
func HashKey(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:])
}

// Store looks up tenants by API key.
type Store struct {
	byHash map[string]Tenant
}

type fileFormat struct {
	Tenants map[string]struct {
		ID            string  `yaml:"id"`
		SamplesPerSec float64 `yaml:"samples_per_sec"`
		Burst         int     `yaml:"burst"`
	} `yaml:"tenants"`
}

// Load reads a tenants file. maxItemsPerRequest is the largest request ingest
// accepts; every tenant's burst must cover it, or a full request could never pass
// the rate limiter.
func Load(path string, maxItemsPerRequest int) (*Store, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	s, err := Parse(data, maxItemsPerRequest)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// Parse is Load for in-memory data.
func Parse(data []byte, maxItemsPerRequest int) (*Store, error) {
	var f fileFormat
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("parse tenants: %w", err)
	}
	if len(f.Tenants) == 0 {
		return nil, fmt.Errorf("no tenants defined")
	}

	s := &Store{byHash: make(map[string]Tenant, len(f.Tenants))}
	ids := make(map[string]string)
	for hash, t := range f.Tenants {
		hash = strings.ToLower(hash)
		if raw, err := hex.DecodeString(hash); err != nil || len(raw) != sha256.Size {
			return nil, fmt.Errorf("tenant %q: key must be a 64-character SHA-256 hex string", t.ID)
		}
		switch {
		case t.ID == "":
			return nil, fmt.Errorf("key %.8s...: id is required", hash)
		case t.SamplesPerSec <= 0:
			return nil, fmt.Errorf("tenant %q: samples_per_sec must be positive", t.ID)
		case t.Burst < maxItemsPerRequest:
			return nil, fmt.Errorf("tenant %q: burst %d is below max_items_per_request %d, so a full request could never be admitted",
				t.ID, t.Burst, maxItemsPerRequest)
		}
		if other, dup := ids[t.ID]; dup {
			return nil, fmt.Errorf("tenant id %q is used by more than one key (%.8s... and %.8s...)", t.ID, other, hash)
		}
		ids[t.ID] = hash
		s.byHash[hash] = Tenant{ID: t.ID, SamplesPerSec: t.SamplesPerSec, Burst: t.Burst}
	}
	return s, nil
}

// Lookup returns the tenant that owns key.
func (s *Store) Lookup(key string) (Tenant, bool) {
	t, ok := s.byHash[HashKey(key)]
	return t, ok
}

// Authenticate reads "authorization: Bearer <key>" from the incoming metadata.
func (s *Store) Authenticate(ctx context.Context) (Tenant, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get("authorization")
	if len(values) == 0 {
		return Tenant{}, status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	scheme, key, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "bearer") || strings.TrimSpace(key) == "" {
		return Tenant{}, status.Error(codes.Unauthenticated, "authorization must be 'Bearer <key>'")
	}
	t, ok := s.Lookup(strings.TrimSpace(key))
	if !ok {
		return Tenant{}, status.Error(codes.Unauthenticated, "unknown API key")
	}
	return t, nil
}

type ctxKey struct{}

// NewContext returns ctx carrying the authenticated tenant.
func NewContext(ctx context.Context, t Tenant) context.Context {
	return context.WithValue(ctx, ctxKey{}, t)
}

// FromContext returns the tenant that NewContext stored.
func FromContext(ctx context.Context) (Tenant, bool) {
	t, ok := ctx.Value(ctxKey{}).(Tenant)
	return t, ok
}
