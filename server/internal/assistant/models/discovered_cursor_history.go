package models

import (
	"context"
	"encoding/json"
	"time"

	"github.com/nwverse/persona/server/internal/devicewire"
	"github.com/nwverse/persona/server/internal/proto"
)

// Cursor CLI history (docs/integrations/runtimes.md "Cursor CLI history"): a node reads the Cursor CLI conversations
// under ~/.cursor only while Cursor is switched on for its computer under Settings › discovered tools
// (execution.discovered_opt_in). The manager tells it with node.configure {"cursor_history": bool}: right after a new
// connection (NodeConnectCalls) and whenever the opt-in changes (updateDiscoveredOptIn). A node never decides the
// opt-in itself; an older node ignores the field and keeps listing nothing.

// cursorHistoryField is the node.configure field (server/internal/node/cursor_history.go).
const cursorHistoryField = "cursor_history"

// cursorShellLauncher is the launcher a node registers for a cursor-agent on its PATH (node/launchers.go).
var cursorShellLauncher = proto.Launcher{Name: "cursor", Agent: "cursor", Source: "zshrc", DisplayName: "Cursor"}

// cursorHistoryAllowed: some Cursor launcher of the machine is switched on. The machine's last-seen launchers are
// asked first (a Cursor found another way has its own source), then the launcher every node registers for Cursor.
func (c *Component) cursorHistoryAllowed(ctx context.Context, machine string) bool {
	for _, l := range c.discoveredSeenSnapshot(ctx)[machine] {
		if l.Agent == "cursor" && c.IsDiscoveredAllowed(ctx, machine, l) {
			return true
		}
	}
	return c.IsDiscoveredAllowed(ctx, machine, cursorShellLauncher)
}

// CursorHistoryNodeCall is the node.configure call that turns the machine's Cursor CLI history on or off.
func (c *Component) CursorHistoryNodeCall(ctx context.Context, machine string) (devicewire.NodeCall, bool) {
	if machine == "" {
		return devicewire.NodeCall{}, false
	}
	raw, err := json.Marshal(map[string]bool{cursorHistoryField: c.cursorHistoryAllowed(ctx, machine)})
	if err != nil {
		return devicewire.NodeCall{}, false
	}
	return devicewire.NodeCall{MachineID: machine, Method: "node.configure", Params: raw}, true
}

// pushCursorHistory tells the online computers (only machine when it is not "") whether to list their Cursor CLI
// history, after the opt-in changed. A computer waiting to be confirmed gets nothing; one that misses it is told on
// its next connection.
func (c *Component) pushCursorHistory(ctx context.Context, machine string) {
	layer := c.host.DeviceLayer()
	if layer == nil {
		return
	}
	for _, d := range c.host.Devices(ctx) {
		if !d.Online || (machine != "" && d.ID != machine && !c.host.SameMachine(d.ID, machine)) || c.host.MachinePending(ctx, d.ID) {
			continue
		}
		go func() {
			// One push at a time, each with the opt-in as it is when it goes: two quick toggles never leave the
			// earlier value last.
			c.cursorPushMu.Lock()
			defer c.cursorPushMu.Unlock()
			// A fresh context: the request's may hold a memo of the opt-in from before a later change.
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			call, ok := c.CursorHistoryNodeCall(cctx, d.ID)
			if !ok {
				return
			}
			if _, err := layer.CallNode(cctx, call.MachineID, call.Method, call.Params); err != nil {
				c.host.Logf("[%s] cursor history configure: %v", call.MachineID, err)
			}
		}()
	}
}
