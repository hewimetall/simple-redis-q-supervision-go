package record

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestPublishAndForgetRoundTrip(t *testing.T) {
	mini := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mini.Addr(), Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()
	if err := client.ZAdd(ctx, SupervisorsKey, redis.Z{Score: 1, Member: "gone.1"}).Err(); err != nil {
		t.Fatal(err)
	}
	soft := uint64(512)
	record := SupervisorRecord{
		Host:        "pod.example",
		PID:         9,
		StartedAt:   50,
		Version:     "1.3.0",
		Queues:      []string{"default"},
		Processes:   1,
		Concurrency: 2,
		MaxTasks:    500,
		ChildSoft:   &soft,
		Recycled:    3,
		Children:    []ChildRecord{{PID: 42, Slot: 0, State: "running", StartedAt: 50}},
	}
	if err := client.HSet(ctx, Key("pod.example.9"), "tasks:42", "4").Err(); err != nil {
		t.Fatal(err)
	}
	if err := Publish(ctx, client, 15, 4, record); err != nil {
		t.Fatal(err)
	}
	got, err := client.HGetAll(ctx, Key("pod.example.9")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if got["host"] != "pod.example" || got["pid"] != "9" || got["version"] != "1.3.0" || got["queues"] != "default" {
		t.Fatalf("%v", got)
	}
	if got["child_soft"] != "512" || got["child_hard"] != "" || got["recycled"] != "3" {
		t.Fatalf("%v", got)
	}
	if got["child:42"] != `{"slot":0,"state":"running","started_at":50,"tasks_done":4,"max_tasks":500}` {
		t.Fatalf("child %s", got["child:42"])
	}
	if _, ok := got["tasks:42"]; !ok {
		t.Fatal("tasks progress must stay beside the child row")
	}
	score, err := client.ZScore(ctx, SupervisorsKey, "pod.example.9").Result()
	if err != nil {
		t.Fatal(err)
	}
	if got["last_seen"] == "" || got["last_seen"] != formatScore(score) {
		t.Fatalf("last_seen %s score %v", got["last_seen"], score)
	}
	if n, err := client.ZScore(ctx, SupervisorsKey, "gone.1").Result(); err == nil {
		t.Fatalf("stale member survived with score %v", n)
	}
	ttl, err := client.TTL(ctx, Key("pod.example.9")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if ttl < 100*time.Second || ttl > 120*time.Second {
		t.Fatalf("ttl %s", ttl)
	}
	if err := Forget(ctx, client, "pod.example", 9); err != nil {
		t.Fatal(err)
	}
	if n, err := client.Exists(ctx, Key("pod.example.9")).Result(); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if _, err := client.ZScore(ctx, SupervisorsKey, "pod.example.9").Result(); err == nil {
		t.Fatal("member still present")
	}
}

func formatScore(score float64) string {
	return strconvFormat(uint64(score))
}

func strconvFormat(v uint64) string {
	return strconvItoa(v)
}

func strconvItoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
