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
