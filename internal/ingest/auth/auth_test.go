package auth

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func yamlFor(key string, rate float64, burst int) []byte {
	return []byte(fmt.Sprintf("tenants:\n  %s:\n    id: acme\n    samples_per_sec: %v\n    burst: %d\n",
		HashKey(key), rate, burst))
}

func ctxWithAuth(v string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", v))
}

func TestHashKeyIsStableSHA256(t *testing.T) {
	// echo -n secret | sha256sum
	const want = "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b"
	if got := HashKey("secret"); got != want {
		t.Errorf("HashKey = %s, want %s", got, want)
	}
}

func TestAuthenticate(t *testing.T) {
	store, err := Parse(yamlFor("good-key", 100, 1000), 1000)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		ctx  context.Context
		code codes.Code
	}{
		{"valid", ctxWithAuth("Bearer good-key"), codes.OK},
		{"scheme is case insensitive", ctxWithAuth("bearer good-key"), codes.OK},
		{"missing metadata", context.Background(), codes.Unauthenticated},
		{"unknown key", ctxWithAuth("Bearer other-key"), codes.Unauthenticated},
		{"wrong scheme", ctxWithAuth("Basic good-key"), codes.Unauthenticated},
		{"no key", ctxWithAuth("Bearer "), codes.Unauthenticated},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tenant, err := store.Authenticate(tt.ctx)
			if got := status.Code(err); got != tt.code {
				t.Fatalf("code = %v, want %v (err %v)", got, tt.code, err)
			}
			if tt.code == codes.OK && tenant.ID != "acme" {
				t.Errorf("tenant = %+v", tenant)
			}
		})
	}
}

func TestTenantInContext(t *testing.T) {
	ctx := NewContext(context.Background(), Tenant{ID: "acme"})
	got, ok := FromContext(ctx)
	if !ok || got.ID != "acme" {
		t.Errorf("FromContext = %+v, %v", got, ok)
	}
	if _, ok := FromContext(context.Background()); ok {
		t.Error("empty context should have no tenant")
	}
}

func TestParseValidation(t *testing.T) {
	h1, h2 := HashKey("k1"), HashKey("k2")
	tests := []struct {
		name string
		data string
		want string // substring of the error
	}{
		{"burst below max items", "tenants:\n  " + h1 + ":\n    id: a\n    samples_per_sec: 10\n    burst: 5\n", "burst 5 is below max_items_per_request 10"},
		{"zero rate", "tenants:\n  " + h1 + ":\n    id: a\n    samples_per_sec: 0\n    burst: 100\n", "samples_per_sec must be positive"},
		{"missing id", "tenants:\n  " + h1 + ":\n    samples_per_sec: 10\n    burst: 100\n", "id is required"},
		{"not a hash", "tenants:\n  plaintext-key:\n    id: a\n    samples_per_sec: 10\n    burst: 100\n", "SHA-256 hex"},
		{"duplicate id", "tenants:\n  " + h1 + ":\n    id: a\n    samples_per_sec: 10\n    burst: 100\n  " + h2 + ":\n    id: a\n    samples_per_sec: 10\n    burst: 100\n", "more than one key"},
		{"unknown field", "tenants:\n  " + h1 + ":\n    id: a\n    rate: 10\n    burst: 100\n", "rate"},
		{"empty", "tenants: {}\n", "no tenants"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.data), 10)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want it to contain %q", err, tt.want)
			}
		})
	}
}
