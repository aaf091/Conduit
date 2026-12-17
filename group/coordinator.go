// Package group implements Conduit's consumer group coordinator: a
// simplified Kafka-style rebalance protocol built around four states
// (Empty, PreparingRebalance, AwaitingSync, Stable), heartbeat-driven
// membership, and round-robin partition assignment.
//
// Simplification vs. real Kafka: instead of holding a rebalance open for a
// join-window while members trickle in, each JoinGroup call immediately
// recomputes group membership ("eager" rebalancing). This trades off some
// unnecessary rebalances (each join briefly perturbs generation) for a
// coordinator that needs no background timers to make progress, which
// keeps it simple to reason about and to unit test deterministically.
package group

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// State is one of the four group lifecycle states.
type State int

const (
	Empty State = iota
	PreparingRebalance
	AwaitingSync
	Stable
)

func (s State) String() string {
	switch s {
	case Empty:
		return "Empty"
	case PreparingRebalance:
		return "PreparingRebalance"
	case AwaitingSync:
		return "AwaitingSync"
	case Stable:
		return "Stable"
	default:
		return "Unknown"
	}
}

var (
	ErrUnknownGroup        = fmt.Errorf("group: unknown group")
	ErrUnknownMember       = fmt.Errorf("group: unknown member")
	ErrIllegalGeneration   = fmt.Errorf("group: illegal generation id")
	ErrRebalanceInProgress = fmt.Errorf("group: rebalance in progress, retry sync")
	ErrNotLeader           = fmt.Errorf("group: only the leader may submit assignments")
)

// Member is one consumer within a group.
type Member struct {
	ID               string
	Topics           []string
	SessionTimeoutMs int32
	LastHeartbeat    time.Time

	// joinedGeneration is the generation this member last (re)joined for.
	// It lets Join distinguish three cases: a brand new member, a member
	// catching up to a rebalance someone else already started, and a
	// member idempotently re-announcing itself after already being stable
	// for the current generation (which should be a no-op, not a new
	// rebalance — otherwise members would keep bumping the generation out
	// from under each other and never converge).
	joinedGeneration int32
}

// memberAssignment is what the leader computed for one member.
type memberAssignment struct {
	topic      string
	partitions []int32
}

// group holds all coordinator-side state for one consumer group.
type group struct {
	id           string
	state        State
	generationID int32
	leaderID     string
	members      map[string]*Member
	nextMemberID int

	// assignments holds the partition assignment submitted by the leader
	// for the current generation, keyed by member ID. It is cleared on
	// every rebalance.
	assignments map[string]memberAssignment
}

// PartitionCounter is implemented by the broker to tell the coordinator
// how many partitions a topic has, so JoinGroupResponse can report it to
// the elected leader for assignment computation.
type PartitionCounter interface {
	PartitionCount(topic string) (int32, bool)
}

// Coordinator manages all consumer groups known to a broker.
type Coordinator struct {
	mu     sync.Mutex
	groups map[string]*group
	parts  PartitionCounter
}

func NewCoordinator(parts PartitionCounter) *Coordinator {
	return &Coordinator{
		groups: make(map[string]*group),
		parts:  parts,
	}
}

func (c *Coordinator) getOrCreateGroup(id string) *group {
	g, ok := c.groups[id]
	if !ok {
		g = &group{
			id:          id,
			state:       Empty,
			members:     make(map[string]*Member),
			assignments: make(map[string]memberAssignment),
		}
		c.groups[id] = g
	}
	return g
}

// JoinResult is returned by Join.
type JoinResult struct {
	MemberID        string
	GenerationID    int32
	IsLeader        bool
	Members         []string // populated only for the leader
	Topics          []string // populated only for the leader
	PartitionCounts []int32  // populated only for the leader, parallel to Topics
}

// Join adds (or refreshes) a member in the group and triggers an eager
// rebalance: generation is incremented and a leader is (re-)elected
// deterministically (lowest member ID) from the current member set.
//
// A special case is handled to guarantee convergence: if this exact
// member already caught up to a now-Stable generation and calls Join
// again with nothing changed (a caller-driven convergence retry, or a
// periodic re-announce), that is treated as an idempotent no-op query
// rather than the start of a brand new rebalance. Without this, two
// members repeatedly calling Join to catch up with each other could keep
// bumping the generation out from under one another forever.
func (c *Coordinator) Join(groupID, memberID string, topics []string, sessionTimeoutMs int32, now time.Time) (JoinResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	g := c.getOrCreateGroup(groupID)

	existing, alreadyKnown := g.members[memberID]
	if memberID == "" {
		g.nextMemberID++
		memberID = fmt.Sprintf("%s-member-%d", groupID, g.nextMemberID)
		alreadyKnown = false
	}

	if alreadyKnown && g.state == Stable && existing.joinedGeneration == g.generationID {
		existing.LastHeartbeat = now
		res := JoinResult{
			MemberID:     memberID,
			GenerationID: g.generationID,
			IsLeader:     memberID == g.leaderID,
		}
		if res.IsLeader {
			res.Members, res.Topics, res.PartitionCounts = c.leaderJoinInfo(g)
		}
		return res, nil
	}

	g.members[memberID] = &Member{
		ID:               memberID,
		Topics:           topics,
		SessionTimeoutMs: sessionTimeoutMs,
		LastHeartbeat:    now,
	}

	// Only start a *new* rebalance (bumping the generation) when this join
	// introduces new information: a genuinely new member, or the group was
	// previously Stable. If a rebalance is already in flight
	// (PreparingRebalance / AwaitingSync) and this member is already known,
	// treat the call as the member catching up to the in-flight rebalance
	// rather than starting another one — otherwise concurrent joiners would
	// keep bumping the generation out from under each other and the group
	// would never converge.
	if !(alreadyKnown && g.state != Stable && g.state != Empty) {
		g.state = PreparingRebalance
		g.generationID++
		g.assignments = make(map[string]memberAssignment)
	}

	leader := electLeader(g.members)
	g.leaderID = leader
	if g.state != Stable {
		g.state = AwaitingSync
	}
	g.members[memberID].joinedGeneration = g.generationID

	res := JoinResult{
		MemberID:     memberID,
		GenerationID: g.generationID,
		IsLeader:     memberID == leader,
	}
	if res.IsLeader {
		res.Members, res.Topics, res.PartitionCounts = c.leaderJoinInfo(g)
	}
	return res, nil
}

// leaderJoinInfo computes the Members/Topics/PartitionCounts fields
// returned to whichever member is currently elected leader.
func (c *Coordinator) leaderJoinInfo(g *group) (members, topics []string, partitionCounts []int32) {
	members = sortedMemberIDs(g.members)
	topicSet := map[string]bool{}
	for _, m := range g.members {
		for _, t := range m.Topics {
			topicSet[t] = true
		}
	}
	for t := range topicSet {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, t := range topics {
		count := int32(0)
		if c.parts != nil {
			if n, ok := c.parts.PartitionCount(t); ok {
				count = n
			}
		}
		partitionCounts = append(partitionCounts, count)
	}
	return members, topics, partitionCounts
}

func electLeader(members map[string]*Member) string {
	ids := sortedMemberIDs(members)
	if len(ids) == 0 {
		return ""
	}
	return ids[0]
}

func sortedMemberIDs(members map[string]*Member) []string {
	ids := make([]string, 0, len(members))
	for id := range members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// SyncResult is returned by Sync.
type SyncResult struct {
	Topic      string
	Partitions []int32
}

// Sync is called by every member after Join. The leader must include the
// full assignment (computed client-side, e.g. via round-robin); other
// members send a nil assignment and simply retrieve what the leader
// submitted. If the leader hasn't submitted yet, followers get
// ErrRebalanceInProgress and should retry.
func (c *Coordinator) Sync(groupID, memberID string, generationID int32, assignments map[string]struct {
	Topic      string
	Partitions []int32
}) (SyncResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	g, ok := c.groups[groupID]
	if !ok {
		return SyncResult{}, ErrUnknownGroup
	}
	if _, ok := g.members[memberID]; !ok {
		return SyncResult{}, ErrUnknownMember
	}
	if generationID != g.generationID {
		return SyncResult{}, ErrIllegalGeneration
	}

	if memberID == g.leaderID && len(assignments) > 0 {
		for mid, a := range assignments {
			g.assignments[mid] = memberAssignment{topic: a.Topic, partitions: a.Partitions}
		}
		g.state = Stable
	}

	if g.state != Stable {
		return SyncResult{}, ErrRebalanceInProgress
	}

	a, ok := g.assignments[memberID]
	if !ok {
		// Leader is stable but didn't assign this member anything
		// (e.g. more members than partitions) — that's valid, empty result.
		return SyncResult{}, nil
	}
	return SyncResult{Topic: a.topic, Partitions: a.partitions}, nil
}

// Heartbeat refreshes a member's liveness. A generation mismatch signals
// the caller must rejoin (its view of the group is stale).
func (c *Coordinator) Heartbeat(groupID, memberID string, generationID int32, now time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	g, ok := c.groups[groupID]
	if !ok {
		return ErrUnknownGroup
	}
	m, ok := g.members[memberID]
	if !ok {
		return ErrUnknownMember
	}
	if generationID != g.generationID {
		return ErrIllegalGeneration
	}
	m.LastHeartbeat = now
	return nil
}

// Leave removes a member immediately and forces a rebalance for whoever
// remains (their next heartbeat will fail with ErrIllegalGeneration,
// prompting them to rejoin).
func (c *Coordinator) Leave(groupID, memberID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	g, ok := c.groups[groupID]
	if !ok {
		return ErrUnknownGroup
	}
	if _, ok := g.members[memberID]; !ok {
		return ErrUnknownMember
	}
	delete(g.members, memberID)

	if len(g.members) == 0 {
		g.state = Empty
		g.leaderID = ""
		g.assignments = make(map[string]memberAssignment)
		return nil
	}

	g.generationID++
	g.assignments = make(map[string]memberAssignment)
	g.leaderID = electLeader(g.members)
	g.state = PreparingRebalance
	return nil
}

// EvictExpired scans all groups for members whose session has timed out
// and removes them, forcing a rebalance. Intended to be called
// periodically (e.g. every heartbeat.interval.ms) by the broker.
func (c *Coordinator) EvictExpired(now time.Time) (evicted []string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, g := range c.groups {
		var expired []string
		for id, m := range g.members {
			deadline := m.LastHeartbeat.Add(time.Duration(m.SessionTimeoutMs) * time.Millisecond)
			if now.After(deadline) {
				expired = append(expired, id)
			}
		}
		for _, id := range expired {
			delete(g.members, id)
			evicted = append(evicted, g.id+"/"+id)
		}
		if len(expired) == 0 {
			continue
		}
		if len(g.members) == 0 {
			g.state = Empty
			g.leaderID = ""
			g.assignments = make(map[string]memberAssignment)
			continue
		}
		g.generationID++
		g.assignments = make(map[string]memberAssignment)
		g.leaderID = electLeader(g.members)
		g.state = PreparingRebalance
	}
	return evicted
}

// State returns the current lifecycle state of a group, for
// diagnostics/testing.
func (c *Coordinator) State(groupID string) (State, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.groups[groupID]
	if !ok {
		return Empty, false
	}
	return g.state, true
}

// MemberCount returns how many members are currently in a group.
func (c *Coordinator) MemberCount(groupID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	g, ok := c.groups[groupID]
	if !ok {
		return 0
	}
	return len(g.members)
}
