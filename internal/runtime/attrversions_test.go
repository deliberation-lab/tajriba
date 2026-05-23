package runtime

import (
	"context"
	"strconv"
	"testing"

	"github.com/empiricaly/tajriba/internal/auth/actor"
	"github.com/empiricaly/tajriba/internal/graph/mgen"
	"github.com/empiricaly/tajriba/internal/models"
	"github.com/empiricaly/tajriba/internal/store"
	"github.com/empiricaly/tajriba/internal/utils/ids"
)

// Helper: write key=val once with the given ephemeral flag set on the
// initial input. After the first call ephemeral propagates from `last`
// per attribute.go's ErrEphemeral/ErrNotEphemeral guards, so passing
// ephemeral on subsequent calls is harmless (and matches how the
// GraphQL `setAttributes` mutation is intended to be used: ephemeral
// only needs to be sent on the first update).
func setAttr(t *testing.T, ctx context.Context, rt *Runtime, scopeID, key, val string, ephemeral bool) {
	t.Helper()

	input := &mgen.SetAttributeInput{NodeID: &scopeID, Key: key, Val: &val}
	if ephemeral {
		eph := true
		input.Ephemeral = &eph
	}

	if _, err := rt.SetAttributes(ctx, []*mgen.SetAttributeInput{input}); err != nil {
		t.Fatalf("set attr: %v", err)
	}
}

// startRuntime spins up an in-memory Runtime + adds one Scope. Returns
// the runtime and the scope id ready for SetAttributes calls.
func startRuntime(t *testing.T) (context.Context, *Runtime, string) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	ctx, err := ids.Init(ctx)
	if err != nil {
		t.Fatalf("ids init: %v", err)
	}

	conn, err := store.Connect(ctx, &store.Config{UseMemory: true})
	if err != nil {
		t.Fatalf("store connect: %v", err)
	}

	ctx = store.SetContext(ctx, conn)
	ctx = actor.SetContext(ctx, &models.User{ID: "user1"})

	rt, err := Start(ctx, nil)
	if err != nil {
		t.Fatalf("start runtime: %v", err)
	}

	kind := "thing"
	name := "s1"
	scope, err := rt.AddScope(ctx, &name, &kind, nil)
	if err != nil {
		t.Fatalf("add scope: %v", err)
	}

	return ctx, rt, scope.ID
}

// TestAttrVersionsGrowUnboundedOnMain demonstrates Bug 2.
//
// Note on the leak surface: HANDOFF.md / forensic-artifacts/INDEX.md
// describe the bug as `objectMap.attrVersions[key]` growing without
// bound, citing load.go:206-213. That code path is only exercised at
// disk-load (Runtime.Start replaying the persisted store). At
// *runtime*, the same shape of bug lives in attribute.go: prepAttributes
// does `a.Versions = append(last.Versions, last)` per SetAttributes
// call, and setAttributes appends to r.attributes / r.attributesMap /
// r.values without ever evicting prior versions. After N same-key
// updates against one scope, scope.AttributesMap[key].Versions has
// N-1 entries and r.attributes has N entries — the chain that the
// production runtime accumulated over ~1.5h and then DeepCopy'd per
// new subscription.
//
// This test exercises the runtime path with the public Runtime API
// (1,000 SetAttributes calls on the same scope+key) and asserts the
// leak is present. When the fix lands the assertion direction inverts.
func TestAttrVersionsGrowUnboundedOnMain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ctx, err := ids.Init(ctx)
	if err != nil {
		t.Fatalf("ids init: %v", err)
	}

	conn, err := store.Connect(ctx, &store.Config{UseMemory: true})
	if err != nil {
		t.Fatalf("store connect: %v", err)
	}
	ctx = store.SetContext(ctx, conn)
	ctx = actor.SetContext(ctx, &models.User{ID: "user1"})

	rt, err := Start(ctx, nil)
	if err != nil {
		t.Fatalf("start runtime: %v", err)
	}

	kind := "thing"
	name := "s1"
	scope, err := rt.AddScope(ctx, &name, &kind, nil)
	if err != nil {
		t.Fatalf("add scope: %v", err)
	}

	const (
		n   = 1000
		key = "lastSeenAt"
	)

	for i := 0; i < n; i++ {
		val := strconv.Itoa(i)
		_, err := rt.SetAttributes(ctx, []*mgen.SetAttributeInput{
			{NodeID: &scope.ID, Key: key, Val: &val},
		})
		if err != nil {
			t.Fatalf("set attr %d: %v", i, err)
		}
	}

	rt.RLock()
	defer rt.RUnlock()

	lk := models.AttributeLookupKey(key, false, nil, "", scope.ID)
	latest, ok := scope.AttributesMap[lk]
	if !ok {
		t.Fatalf("scope.AttributesMap[%q] missing", lk)
	}

	versionsLen := len(latest.Versions)
	attributesLen := len(rt.attributes)

	t.Logf("after %d SetAttributes on (scope=%s, key=%q):", n, scope.ID, key)
	t.Logf("  scope.AttributesMap[key].Versions len = %d  (latest .Version=%d)", versionsLen, latest.Version)
	t.Logf("  rt.attributes (slice)                 = %d", attributesLen)
	t.Logf("  rt.attributesMap (by ID)              = %d", len(rt.attributesMap))
	t.Logf("  rt.values (by ID)                     = %d", len(rt.values))
	t.Logf("  scope.Attributes (active only)        = %d", len(scope.Attributes))

	if versionsLen < n-1 {
		t.Fatalf("expected latest.Versions to retain >= %d prior versions on main (bug); got %d", n-1, versionsLen)
	}
	if attributesLen < n {
		t.Fatalf("expected rt.attributes to retain >= %d entries on main (bug); got %d", n, attributesLen)
	}
}

// TestEphemeralAttrsAreTrulyTransient asserts the FIX for ephemeral
// attribute retention: after N SetAttributes calls against the same
// scope+key with ephemeral=true, the runtime must NOT retain prior
// versions in memory.
//
// The bug: the `ephemeral` flag (added in ca23f2d) gates conn.Save()
// at setAttributes (attribute.go:212) but does not gate the in-memory
// version-chain accumulation in prepAttributes (attribute.go:195-196)
// nor the runtime entity registry appends in setAttributes
// (attribute.go:255-257). Without the fix, the ephemeral path leaks
// just like non-ephemeral (see TestAttrVersionsGrowUnboundedOnMain).
//
// The schema (internal/graph/schema/attribute.graphqls:38-43) documents
// ephemeral attrs as "not stored in the database and ... only synced
// to the connected clients" and an ephemeral attr "cannot become
// non-ephemeral and vice versa" — so any retained .Versions chain on
// an ephemeral attr can never be queried via the documented
// `versions(after, first, before, last)` API in a way that survives a
// runtime restart. Retention is pure dead memory.
//
// Post-fix invariants checked here:
//   - latest.Versions == 0 (no version chain on ephemeral)
//   - rt.attributes (slice) does NOT grow with ephemeral updates
//   - rt.attributesMap / rt.values do NOT grow with ephemeral updates
//     (the scope's AddScope itself populates a couple entries; we
//     assert the *delta* is zero across the N updates)
//   - latest.Version counter still increments (semantic continuity for
//     "Nth update"; cheap; resolvers that read Version stay correct)
func TestEphemeralAttrsAreTrulyTransient(t *testing.T) {
	ctx, rt, scopeID := startRuntime(t)

	const (
		n   = 1000
		key = "lastSeenAt"
	)

	// Baseline: capture registry sizes BEFORE any of our ephemeral
	// writes. AddScope itself populates a few entries unrelated to
	// our test (scope record, system service, global scope). We only
	// care about delta across the N writes.
	rt.RLock()
	baselineAttrs := len(rt.attributes)
	baselineMap := len(rt.attributesMap)
	baselineValues := len(rt.values)
	rt.RUnlock()

	for i := 0; i < n; i++ {
		setAttr(t, ctx, rt, scopeID, key, strconv.Itoa(i), true)
	}

	rt.RLock()
	defer rt.RUnlock()

	lk := models.AttributeLookupKey(key, false, nil, "", scopeID)
	latest, ok := scope0(rt, scopeID).AttributesMap[lk]
	if !ok {
		t.Fatalf("scope.AttributesMap[%q] missing", lk)
	}

	deltaAttrs := len(rt.attributes) - baselineAttrs
	deltaMap := len(rt.attributesMap) - baselineMap
	deltaValues := len(rt.values) - baselineValues

	t.Logf("after %d ephemeral SetAttributes on (scope=%s, key=%q):", n, scopeID, key)
	t.Logf("  scope.AttributesMap[key].Versions len = %d  (latest .Version=%d)", len(latest.Versions), latest.Version)
	t.Logf("  rt.attributes delta                    = %d", deltaAttrs)
	t.Logf("  rt.attributesMap delta                 = %d", deltaMap)
	t.Logf("  rt.values delta                        = %d", deltaValues)
	t.Logf("  latest.Ephemeral                       = %v", latest.Ephemeral)

	if !latest.Ephemeral {
		t.Fatalf("latest attribute should be ephemeral; got Ephemeral=false")
	}
	if len(latest.Versions) != 0 {
		t.Fatalf("ephemeral attribute must not retain prior versions; got len(Versions)=%d", len(latest.Versions))
	}
	if deltaAttrs > 1 {
		t.Fatalf("ephemeral updates must not grow rt.attributes beyond 1 active entry; got delta=%d after %d updates", deltaAttrs, n)
	}
	if deltaMap > 1 {
		t.Fatalf("ephemeral updates must not grow rt.attributesMap beyond 1 active entry; got delta=%d after %d updates", deltaMap, n)
	}
	if deltaValues > 1 {
		t.Fatalf("ephemeral updates must not grow rt.values beyond 1 active entry; got delta=%d after %d updates", deltaValues, n)
	}
	// Counter continuity: Version should still be N (semantic "Nth
	// update" is preserved even though the .Versions slice isn't).
	if latest.Version != n {
		t.Fatalf("ephemeral .Version counter must still reflect update count; got Version=%d, want %d", latest.Version, n)
	}
}

// scope0 fetches a scope by ID with the runtime lock already held.
func scope0(rt *Runtime, id string) *models.Scope {
	for _, s := range rt.scopes {
		if s.ID == id {
			return s
		}
	}
	panic("scope not found: " + id)
}
