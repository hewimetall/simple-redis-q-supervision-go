package record

import "testing"

func i32p(v int32) *int32 { return &v }

func u64p(v uint64) *uint64 { return &v }

func TestClassifyAndCounters(t *testing.T) {
	assertClass(t, SentSignal{}, nil, nil, "running", "")
	assertClass(t, Usr1("memory_soft"), nil, nil, "draining", "memory_soft")
	assertClass(t, Usr1("memory_ratio"), nil, nil, "draining", "memory_ratio")
	assertClass(t, Usr1("shutdown"), nil, nil, "draining", "shutdown")
	assertClass(t, Usr1("memory_soft"), i32p(0), nil, "exited", "memory_soft")
	assertClass(t, Usr1("memory_ratio"), i32p(0), nil, "exited", "memory_ratio")
	assertClass(t, Usr1("shutdown"), i32p(0), nil, "exited", "shutdown")
	assertClass(t, SentSignal{}, i32p(0), nil, "exited", "max_tasks")
	assertClass(t, Kill("memory_hard"), nil, nil, "killed", "memory_hard")
	assertClass(t, Kill("memory_ratio"), nil, nil, "killed", "memory_ratio")
	assertClass(t, Kill("memory_hard"), nil, i32p(9), "killed", "memory_hard")
	assertClass(t, Kill("memory_ratio"), nil, i32p(9), "killed", "memory_ratio")
	assertClass(t, SentSignal{}, i32p(2), nil, "killed", "ping_budget")
	assertClass(t, SentSignal{}, nil, i32p(9), "killed", "sigkill")
	assertClass(t, Usr1("memory_soft"), nil, i32p(9), "killed", "sigkill")
	assertClass(t, SentSignal{}, i32p(1), nil, "killed", "crash")
	assertClass(t, SentSignal{}, nil, i32p(15), "killed", "crash")

	recycled := Start(1)
	var counters Counters
	recycled.ApplyExit(i32p(0), nil, 10, &counters)
	if counters.Recycled != 1 || counters.Restarts != 0 {
		t.Fatal(counters)
	}
	if recycled.Record().Reason == nil || *recycled.Record().Reason != "max_tasks" {
		t.Fatal(recycled.Record())
	}

	soft := Start(1)
	counters = Counters{}
	soft.ApplySignal(Usr1("memory_soft"), &counters)
	if counters.Drains != 1 || soft.Record().State != "draining" {
		t.Fatal(counters, soft.Record())
	}
	soft.ApplySignal(Usr1("shutdown"), &counters)
	if counters.Drains != 1 || soft.Signal.cause != "memory_soft" {
		t.Fatal("second drain must keep the first cause", counters, soft.Signal)
	}

	shutdown := Start(1)
	counters = Counters{}
	shutdown.ApplySignal(Usr1("shutdown"), &counters)
	if counters.Drains != 0 || shutdown.Record().Reason == nil || *shutdown.Record().Reason != "shutdown" {
		t.Fatal(counters, shutdown.Record())
	}

	for _, cause := range []string{"memory_hard", "memory_ratio"} {
		track := Start(1)
		counters = Counters{}
		track.ApplySignal(Kill(cause), &counters)
		if counters.Kills != 1 || counters.Restarts != 1 || track.Record().State != "killed" || track.EndedAt != nil {
			t.Fatal(cause, counters, track)
		}
		track.ApplyExit(nil, i32p(9), 20, &counters)
		if counters.Kills != 1 || counters.Restarts != 1 || track.Record().Exit == nil || *track.Record().Exit != 9 {
			t.Fatal(cause, counters, track.Record())
		}
	}

	for _, tc := range []struct {
		code   *int32
		term   *int32
		reason string
	}{
		{i32p(2), nil, "ping_budget"},
		{nil, i32p(9), "sigkill"},
		{i32p(1), nil, "crash"},
	} {
		track := Start(1)
		counters = Counters{}
		track.ApplyExit(tc.code, tc.term, 5, &counters)
		if counters.Restarts != 1 || counters.Kills != 0 || counters.Recycled != 0 {
			t.Fatal(tc.reason, counters)
		}
		if track.Record().Reason == nil || *track.Record().Reason != tc.reason {
			t.Fatal(tc.reason, track.Record())
		}
	}

	drained := Start(1)
	counters = Counters{}
	drained.ApplySignal(Usr1("memory_soft"), &counters)
	drained.ApplyExit(i32p(0), nil, 30, &counters)
	if counters.Drains != 1 || counters.Recycled != 1 || counters.Kills != 0 || counters.Restarts != 0 {
		t.Fatal(counters)
	}
	if drained.Record().State != "exited" {
		t.Fatal(drained.Record().State)
	}

	both := Start(1)
	counters = Counters{}
	both.ApplySignal(Usr1("memory_ratio"), &counters)
	both.ApplySignal(Kill("memory_hard"), &counters)
	if counters.Drains != 1 || counters.Kills != 1 || counters.Restarts != 1 || counters.Recycled != 0 {
		t.Fatal(counters)
	}
	both.ApplySignal(Kill("memory_ratio"), &counters)
	if counters.Kills != 1 || both.Record().Reason == nil || *both.Record().Reason != "memory_hard" {
		t.Fatal(counters, both.Record())
	}

	once := Start(1)
	counters = Counters{}
	once.ApplyExit(i32p(0), nil, 10, &counters)
	once.ApplyExit(i32p(1), nil, 11, &counters)
	if counters.Recycled != 1 || counters.Restarts != 0 || once.EndedAt == nil || *once.EndedAt != 10 || once.ExitCode == nil || *once.ExitCode != 0 {
		t.Fatal(counters, once)
	}
}

func TestExitBeforeHeartbeatSharesRedisClock(t *testing.T) {
	child := Start(0)
	var counters Counters
	child.ApplyExit(i32p(0), nil, 0, &counters)
	const now = uint64(1_700_000_000)
	StampClocks(&child, now)
	if child.StartedAt != now || child.EndedAt == nil || *child.EndedAt != now {
		t.Fatal(child)
	}
	if FinishedExpired(child.EndedAt, now, 40) {
		t.Fatal("a row stamped with this TIME must survive the publish")
	}
}

func TestPruneFinished(t *testing.T) {
	const retain = 120
	const now = 10_000
	if !FinishedExpired(u64p(now-retain), now, retain) {
		t.Fatal("exact window")
	}
	if FinishedExpired(u64p(now-retain+1), now, retain) || FinishedExpired(nil, now, retain) {
		t.Fatal("still inside the window")
	}
	children := []ChildRecord{
		{PID: 1, Slot: 1, State: "exited", EndedAt: u64p(now - retain)},
		{PID: 2, Slot: 2, State: "exited", EndedAt: u64p(now - retain + 1)},
		{PID: 3, Slot: 3, State: "running"},
	}
	kept := PruneFinished(children, now, retain)
	if len(kept) != 2 || kept[0].Slot != 2 || kept[1].Slot != 3 {
		t.Fatalf("%+v", kept)
	}
}

func TestChildJSONMatchesSerdeOrder(t *testing.T) {
	running := Start(0)
	running.StartedAt = 50
	row := running.Record()
	assertJSON(t, row, `{"slot":0,"state":"running","started_at":50}`)
	rss := uint64(10)
	running.RSS = &rss
	row = running.Record()
	assertJSON(t, row, `{"slot":0,"state":"running","rss":10,"started_at":50}`)

	exited := Start(1)
	var counters Counters
	exited.StartedAt = 10
	exited.ApplyExit(i32p(0), nil, 11, &counters)
	assertJSON(t, exited.Record(), `{"slot":1,"state":"exited","reason":"max_tasks","started_at":10,"ended_at":11,"exit":0}`)

	killed := Start(1)
	counters = Counters{}
	killed.StartedAt = 10
	killed.ApplySignal(Kill("memory_hard"), &counters)
	killed.ApplyExit(nil, i32p(9), 20, &counters)
	assertJSON(t, killed.Record(), `{"slot":1,"state":"killed","reason":"memory_hard","started_at":10,"ended_at":20,"exit":9}`)

	ping := Start(1)
	ping.StartedAt = 1
	ping.ApplyExit(i32p(2), nil, 2, &counters)
	assertJSON(t, ping.Record(), `{"slot":1,"state":"killed","reason":"ping_budget","started_at":1,"ended_at":2,"exit":2}`)
}

func TestPublishRestoresProgressAndDropsStaleChildren(t *testing.T) {
	record := SupervisorRecord{
		Host:        "worker.example",
		PID:         9,
		StartedAt:   100,
		Version:     "1.3.0",
		Queues:      []string{"default", "bulk"},
		Processes:   2,
		Concurrency: 4,
		MaxTasks:    500,
		Children: []ChildRecord{{
			PID:       42,
			Slot:      1,
			State:     "running",
			StartedAt: 100,
		}},
	}
	existing := map[string]string{
		"tasks:42": "7",
		"child:7":  `{"slot":0,"state":"exited","started_at":1,"ended_at":2,"exit":0}`,
		"tasks:7":  "3",
		"child:42": `{"slot":1,"state":"running","started_at":100,"tasks_done":4,"max_tasks":500}`,
	}
	fields, stale, ttl, member := BuildPublish(1_000, 15, 4, record, existing)
	if member != "worker.example.9" || ttl != 120 {
		t.Fatalf("member %s ttl %d", member, ttl)
	}
	got := map[string]string{}
	for _, field := range fields {
		got[field.Name] = field.Value
	}
	if got["queues"] != "default,bulk" || got["version"] != "1.3.0" || got["last_seen"] != "1000" {
		t.Fatalf("%v", got)
	}
	if got["child_soft"] != "" || got["child_hard"] != "" {
		t.Fatalf("empty optional limits: %q %q", got["child_soft"], got["child_hard"])
	}
	const wantChild = `{"slot":1,"state":"running","started_at":100,"tasks_done":7,"max_tasks":500}`
	if got["child:42"] != wantChild {
		t.Fatalf("child json %s", got["child:42"])
	}
	if len(stale) != 2 || stale[0] != "child:7" || stale[1] != "tasks:7" {
		t.Fatalf("stale %v", stale)
	}
	if Key(member) != "simple_q:supervisor:worker.example.9" {
		t.Fatal(Key(member))
	}
}

func TestLooseTasksCount(t *testing.T) {
	value, ok := parseU64Loose(" 12.6 ")
	if !ok || value != 13 {
		t.Fatal(value, ok)
	}
	if _, ok := parseU64Loose(""); ok {
		t.Fatal("empty")
	}
}

func assertClass(t *testing.T, signal SentSignal, code, term *int32, state, reason string) {
	t.Helper()
	track := ChildTrack{Signal: signal, ExitCode: code, TermSignal: term}
	row := track.Record()
	if row.State != state {
		t.Fatalf("state %s, want %s (%+v)", row.State, state, track)
	}
	got := ""
	if row.Reason != nil {
		got = *row.Reason
	}
	if got != reason {
		t.Fatalf("reason %q, want %q", got, reason)
	}
}

func assertJSON(t *testing.T, row ChildRecord, want string) {
	t.Helper()
	got, err := row.JSON()
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("json %s\nwant %s", got, want)
	}
}
