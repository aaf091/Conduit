package group

import (
	"testing"
	"time"
)

type fakeParts struct{ counts map[string]int32 }

func (f fakeParts) PartitionCount(topic string) (int32, bool) {
	n, ok := f.counts[topic]
	return n, ok
}

func TestSingleMemberJoinBecomesLeader(t *testing.T) {
	c := NewCoordinator(fakeParts{counts: map[string]int32{"orders": 4}})
	now := time.Now()

	res, err := c.Join("g1", "", []string{"orders"}, 30000, now)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if !res.IsLeader {
		t.Fatalf("solo joiner should be leader")
	}
	if res.GenerationID != 1 {
		t.Fatalf("expected generation 1, got %d", res.GenerationID)
	}
	if len(res.Members) != 1 {
		t.Fatalf("expected 1 member, got %v", res.Members)
	}
	if len(res.PartitionCounts) != 1 || res.PartitionCounts[0] != 4 {
		t.Fatalf("expected partition count [4], got %v", res.PartitionCounts)
	}
}

func TestSecondMemberTriggersRebalance(t *testing.T) {
	c := NewCoordinator(fakeParts{counts: map[string]int32{"orders": 4}})
	now := time.Now()

	res1, err := c.Join("g1", "", []string{"orders"}, 30000, now)
	if err != nil {
		t.Fatalf("join1: %v", err)
	}
	res2, err := c.Join("g1", "", []string{"orders"}, 30000, now)
	if err != nil {
		t.Fatalf("join2: %v", err)
	}

	if res2.GenerationID <= res1.GenerationID {
		t.Fatalf("expected generation to advance: %d -> %d", res1.GenerationID, res2.GenerationID)
	}
	// Leader is elected deterministically (lowest member ID) so member-1 stays leader.
	if !res1.IsLeader && !res2.IsLeader {
		t.Fatalf("expected exactly one leader across joins")
	}

	st, ok := c.State("g1")
	if !ok || st != AwaitingSync {
		t.Fatalf("expected AwaitingSync after joins, got %v", st)
	}
}

func TestSyncFollowerWaitsForLeader(t *testing.T) {
	c := NewCoordinator(fakeParts{counts: map[string]int32{"orders": 4}})
	now := time.Now()

	res1, _ := c.Join("g1", "", []string{"orders"}, 30000, now)
	res2, _ := c.Join("g1", "", []string{"orders"}, 30000, now)

	leaderID, followerID := res1.MemberID, res2.MemberID
	if res2.IsLeader {
		leaderID, followerID = res2.MemberID, res1.MemberID
	}

	// Follower syncs first: should get ErrRebalanceInProgress since leader
	// hasn't submitted assignments yet.
	_, err := c.Sync("g1", followerID, res2.GenerationID, nil)
	if err != ErrRebalanceInProgress {
		t.Fatalf("expected ErrRebalanceInProgress, got %v", err)
	}

	// Leader submits assignment for both members.
	assignments := map[string]struct {
		Topic      string
		Partitions []int32
	}{
		leaderID:   {Topic: "orders", Partitions: []int32{0, 1}},
		followerID: {Topic: "orders", Partitions: []int32{2, 3}},
	}
	leaderResult, err := c.Sync("g1", leaderID, res2.GenerationID, assignments)
	if err != nil {
		t.Fatalf("leader sync: %v", err)
	}
	if len(leaderResult.Partitions) != 2 {
		t.Fatalf("expected leader to get 2 partitions, got %v", leaderResult.Partitions)
	}

	// Now follower retries and should get its assignment.
	followerResult, err := c.Sync("g1", followerID, res2.GenerationID, nil)
	if err != nil {
		t.Fatalf("follower sync: %v", err)
	}
	if len(followerResult.Partitions) != 2 {
		t.Fatalf("expected follower to get 2 partitions, got %v", followerResult.Partitions)
	}

	st, _ := c.State("g1")
	if st != Stable {
		t.Fatalf("expected Stable after both synced, got %v", st)
	}
}

func TestHeartbeatIllegalGeneration(t *testing.T) {
	c := NewCoordinator(fakeParts{counts: map[string]int32{"orders": 2}})
	now := time.Now()

	res, _ := c.Join("g1", "", []string{"orders"}, 30000, now)
	if err := c.Heartbeat("g1", res.MemberID, res.GenerationID, now); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if err := c.Heartbeat("g1", res.MemberID, res.GenerationID+1, now); err != ErrIllegalGeneration {
		t.Fatalf("expected ErrIllegalGeneration, got %v", err)
	}
}

func TestHeartbeatUnknownMember(t *testing.T) {
	c := NewCoordinator(fakeParts{})
	now := time.Now()
	c.Join("g1", "", []string{"orders"}, 30000, now)

	if err := c.Heartbeat("g1", "ghost", 1, now); err != ErrUnknownMember {
		t.Fatalf("expected ErrUnknownMember, got %v", err)
	}
}

func TestLeaveTriggersRebalanceForRemaining(t *testing.T) {
	c := NewCoordinator(fakeParts{counts: map[string]int32{"orders": 2}})
	now := time.Now()

	res1, _ := c.Join("g1", "", []string{"orders"}, 30000, now)
	res2, _ := c.Join("g1", "", []string{"orders"}, 30000, now)

	if err := c.Leave("g1", res1.MemberID); err != nil {
		t.Fatalf("leave: %v", err)
	}

	// The remaining member's old generation should now be stale.
	if err := c.Heartbeat("g1", res2.MemberID, res2.GenerationID, now); err != ErrIllegalGeneration {
		t.Fatalf("expected ErrIllegalGeneration after peer left, got %v", err)
	}
	if c.MemberCount("g1") != 1 {
		t.Fatalf("expected 1 member remaining, got %d", c.MemberCount("g1"))
	}
}

func TestLeaveLastMemberEmptiesGroup(t *testing.T) {
	c := NewCoordinator(fakeParts{})
	now := time.Now()
	res, _ := c.Join("g1", "", []string{"orders"}, 30000, now)

	if err := c.Leave("g1", res.MemberID); err != nil {
		t.Fatalf("leave: %v", err)
	}
	st, ok := c.State("g1")
	if !ok || st != Empty {
		t.Fatalf("expected Empty state, got %v", st)
	}
}

func TestEvictExpiredSessions(t *testing.T) {
	c := NewCoordinator(fakeParts{counts: map[string]int32{"orders": 2}})
	start := time.Now()

	res1, _ := c.Join("g1", "", []string{"orders"}, 1000, start) // 1s timeout
	res2, _ := c.Join("g1", "", []string{"orders"}, 30000, start)

	// Member 1 stops heartbeating; member 2 keeps going.
	later := start.Add(2 * time.Second)
	c.Heartbeat("g1", res2.MemberID, res2.GenerationID, later)

	evicted := c.EvictExpired(later)
	if len(evicted) != 1 {
		t.Fatalf("expected 1 eviction, got %v", evicted)
	}
	if c.MemberCount("g1") != 1 {
		t.Fatalf("expected 1 member remaining after eviction, got %d", c.MemberCount("g1"))
	}
	_ = res1
}

func TestRejoinAfterEvictionGetsNewGeneration(t *testing.T) {
	c := NewCoordinator(fakeParts{counts: map[string]int32{"orders": 2}})
	start := time.Now()

	res1, _ := c.Join("g1", "", []string{"orders"}, 1000, start)
	later := start.Add(2 * time.Second)
	c.EvictExpired(later)

	res2, err := c.Join("g1", "", []string{"orders"}, 1000, later)
	if err != nil {
		t.Fatalf("rejoin: %v", err)
	}
	if res2.GenerationID <= res1.GenerationID {
		t.Fatalf("expected new generation after rejoin: %d -> %d", res1.GenerationID, res2.GenerationID)
	}
}
