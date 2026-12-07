//go:build !assistant_shard || assistant_task

package assistant

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
	"testing"

	"github.com/nwverse/persona/server/internal/devices"
	"github.com/nwverse/persona/server/internal/devicewire"
)

// cursorHistoryOf reads node.configure {"cursor_history"} from the calls, false when none carries it.
func cursorHistoryOf(t *testing.T, calls []devicewire.NodeCall) (on, found bool) {
	t.Helper()
	for _, c := range calls {
		if c.Method != "node.configure" {
			continue
		}
		var p struct {
			CursorHistory *bool `json:"cursor_history"`
		}
		if err := json.Unmarshal(c.Params, &p); err != nil {
			t.Fatal(err)
		}
		if p.CursorHistory != nil {
			return *p.CursorHistory, true
		}
	}
	return false, false
}

// A computer's Cursor CLI history follows its Cursor launcher's opt-in: off until Cursor is switched on for it under
// Settings › discovered tools (only for that computer), and the switch is pushed to an online node at once.
func TestCursorHistoryFollowsTheDiscoveredOptIn(t *testing.T) {
	s, _ := discoveredTestService(t)
	ctx := context.Background()

	for _, machine := range []string{"box-a", "box-b"} {
		if on, found := cursorHistoryOf(t, s.models().NodeConnectCalls(ctx, machine)); !found || on {
			t.Fatalf("%s: a new connection is told cursor_history false (found %v, on %v)", machine, found, on)
		}
	}

	devs := &cursorDevs{machines: []devices.Summary{{ID: "box-a", Online: true}, {ID: "box-b", Online: true}}}
	s.devs = devs

	rec := request(s, http.MethodPut, "/api/v1/execution/discovered", `{"machine":"box-a","source":"zshrc","launcher":"cursor","enabled":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT enable cursor: %d %s", rec.Code, rec.Body.String())
	}
	if on, _ := cursorHistoryOf(t, s.models().NodeConnectCalls(ctx, "box-a")); !on {
		t.Fatal("box-a: on once Cursor is switched on for it")
	}
	if on, _ := cursorHistoryOf(t, s.models().NodeConnectCalls(ctx, "box-b")); on {
		t.Fatal("box-b: the opt-in is per computer")
	}
	waitUntil(t, func() bool { return devs.last("box-a") == "true" })
	if got := devs.last("box-b"); got != "" {
		t.Fatalf("only the computer whose opt-in changed is told: box-b got %q", got)
	}

	rec = request(s, http.MethodPut, "/api/v1/execution/discovered", `{"machine":"box-a","source":"zshrc","launcher":"cursor","enabled":false}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT disable cursor: %d %s", rec.Code, rec.Body.String())
	}
	if on, _ := cursorHistoryOf(t, s.models().NodeConnectCalls(ctx, "box-a")); on {
		t.Fatal("box-a: off again once Cursor is switched off")
	}
	waitUntil(t, func() bool { return devs.last("box-a") == "false" })
}

// cursorDevs is a fleet whose nodes take node.configure and remember the cursor_history each was told.
type cursorDevs struct {
	Devices
	machines []devices.Summary
	mu       sync.Mutex
	told     map[string][]string
}

func (d *cursorDevs) List() []devices.Summary    { return d.machines }
func (d *cursorDevs) Has(id string) bool         { return true }
func (d *cursorDevs) Canonical(id string) string { return id }

func (d *cursorDevs) CallNode(_ context.Context, id, method string, params json.RawMessage) (json.RawMessage, error) {
	if method != "node.configure" {
		return json.RawMessage(`{}`), nil
	}
	var p struct {
		CursorHistory *bool `json:"cursor_history"`
	}
	_ = json.Unmarshal(params, &p)
	if p.CursorHistory != nil {
		d.mu.Lock()
		if d.told == nil {
			d.told = map[string][]string{}
		}
		d.told[id] = append(d.told[id], strconv.FormatBool(*p.CursorHistory))
		d.mu.Unlock()
	}
	return json.RawMessage(`{}`), nil
}

// last is the last cursor_history the computer was told, "" for none.
func (d *cursorDevs) last(id string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if l := d.told[id]; len(l) > 0 {
		return l[len(l)-1]
	}
	return ""
}
