package fixtures

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func NewTestValkey(t *testing.T) string {
	t.Helper()

	if testing.Short() {
		t.Skip("skipping integration test: -short flag set (Docker required)")
	}

	ctx := context.Background()

	req := testcontainers.ContainerRequest{
		Image:        "valkey/valkey:9.2-alpine",
		ExposedPorts: []string{"6379/tcp"},
		WaitingFor:   wait.ForListeningPort("6379/tcp").WithStartupTimeout(60 * time.Second),
	}
	container, host, port, err := startWithMappedPort(ctx, req, func(ctx context.Context, c testcontainers.Container) (string, error) {
		p, err := c.MappedPort(ctx, "6379")
		return p.Port(), err
	})
	if err != nil {
		t.Fatalf("fixtures.NewTestValkey: start container: %v", err)
	}
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })
	addr := host + ":" + port

	client := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = client.Close() }()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if err := client.Ping(ctx).Err(); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fixtures.NewTestValkey: server never became reachable: %v", err)
		}
		time.Sleep(200 * time.Millisecond)
	}

	return addr
}
