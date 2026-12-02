package record

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Dial opens a Redis 7/8 connection. RESP2 keeps the hash commands identical on both.
func Dial(url string) (*redis.Client, error) {
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("REDIS_URL: %w", err)
	}
	opt.Protocol = 2
	return redis.NewClient(opt), nil
}

// Publish writes one heartbeat. Finished children older than two windows are left
// out, and child:* / tasks:* fields that no longer belong are removed. The hash
// itself is not deleted.
func Publish(ctx context.Context, client *redis.Client, heartbeat, missed uint64, record SupervisorRecord) error {
	member := Member(record.Host, record.PID)
	key := Key(member)
	pipe := client.Pipeline()
	timeCmd := pipe.Do(ctx, "TIME")
	hashCmd := pipe.HGetAll(ctx, key)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("failed to read Redis time: %w", err)
	}
	now, err := redisTime(timeCmd.Val())
	if err != nil {
		return err
	}
	existing, err := stringMap(hashCmd.Val())
	if err != nil {
		return err
	}
	fields, stale, ttl, member := BuildPublish(now, heartbeat, missed, record, existing)
	write := client.Pipeline()
	args := make([]interface{}, 0, 2+2*len(fields))
	args = append(args, "HSET", key)
	for _, field := range fields {
		args = append(args, field.Name, field.Value)
	}
	write.Do(ctx, args...)
	if len(stale) > 0 {
		delArgs := make([]interface{}, 0, 2+len(stale))
		delArgs = append(delArgs, "HDEL", key)
		for _, name := range stale {
			delArgs = append(delArgs, name)
		}
		write.Do(ctx, delArgs...)
	}
	write.Expire(ctx, key, time.Duration(ttl)*time.Second)
	write.ZAdd(ctx, SupervisorsKey, redis.Z{Score: float64(now), Member: member})
	write.ZRemRangeByScore(ctx, SupervisorsKey, "-inf", "("+strconv.FormatUint(Cutoff(now, heartbeat, missed), 10))
	if _, err := write.Exec(ctx); err != nil {
		return fmt.Errorf("failed to publish a supervisor: %w", err)
	}
	return nil
}

// Forget drops the supervisor hash and its sorted-set member after an orderly stop.
func Forget(ctx context.Context, client *redis.Client, host string, pid uint32) error {
	member := Member(host, pid)
	pipe := client.Pipeline()
	pipe.Del(ctx, Key(member))
	pipe.ZRem(ctx, SupervisorsKey, member)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("failed to remove a supervisor: %w", err)
	}
	return nil
}

// Seconds reads Redis TIME.
func Seconds(ctx context.Context, client *redis.Client) (uint64, error) {
	value, err := client.Do(ctx, "TIME").Result()
	if err != nil {
		return 0, fmt.Errorf("failed to read Redis time: %w", err)
	}
	return redisTime(value)
}

func redisTime(value interface{}) (uint64, error) {
	items, ok := value.([]interface{})
	if !ok || len(items) == 0 {
		return 0, fmt.Errorf("Redis TIME returned no seconds")
	}
	text, ok := scalar(items[0])
	if !ok {
		return 0, fmt.Errorf("Redis TIME seconds were not an integer")
	}
	seconds, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("Redis TIME seconds were not an integer")
	}
	return seconds, nil
}

func stringMap(value interface{}) (map[string]string, error) {
	switch typed := value.(type) {
	case nil:
		return map[string]string{}, nil
	case map[string]string:
		return typed, nil
	case []interface{}:
		out := make(map[string]string, len(typed)/2)
		for i := 0; i+1 < len(typed); i += 2 {
			key, okKey := scalar(typed[i])
			field, okField := scalar(typed[i+1])
			if okKey && okField {
				out[key] = field
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("supervisor publish expected the current hash")
	}
}

func scalar(value interface{}) (string, bool) {
	switch typed := value.(type) {
	case string:
		return typed, true
	case []byte:
		return string(typed), true
	case int64:
		return strconv.FormatInt(typed, 10), true
	case int:
		return strconv.Itoa(typed), true
	default:
		return "", false
	}
}
