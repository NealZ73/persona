package node

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nwverse/persona/server/internal/host"
	"github.com/nwverse/persona/server/internal/nodeclient"
	"github.com/nwverse/persona/server/internal/proto"
	"github.com/nwverse/persona/server/internal/sessionhistory"
)

const (
	cursorPaneConv  = "d347d7ba-2fc0-455e-b4b4-cc1af2b96f96"
	cursorPaneOther = "6c2b8c00-1111-4111-8111-111111111111"
	cursorPaneCwd   = "/work/stargaze"
	cursorPane      = "w5:p1"
)

func cursorToolLine(name string, input map[string]any) string {
	b, _ := json.Marshal(map[string]any{"role": "assistant", "message": map[string]any{"content": []any{
		map[string]any{"type": "tool_use", "name": name, "input": input}}}})
	return string(b)
}

const cursorTurnEnded = `{"type":"turn_ended","status":"success"}`

// writeCursorPaneChat lays out a conversation as cursor-agent does for cwd: chats/<md5(cwd)>/<uuid>/meta.json and
// projects/<slug>/agent-transcripts/<uuid>/<uuid>.jsonl. It returns the transcript.
func writeCursorPaneChat(t *testing.T, root, cwd, native, title string, created time.Time, lines ...string) string {
	t.Helper()
	chat := filepath.Join(cursorWorkspaceDir(root, cwd), native)
	if err := os.MkdirAll(chat, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chat, "store.db"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	meta, _ := json.Marshal(map[string]any{"schemaVersion": 1, "createdAtMs": created.UnixMilli(), "hasConversation": true,
		"title": title, "cwd": cwd})
	if err := os.WriteFile(filepath.Join(chat, "meta.json"), meta, 0o600); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "projects", "work-stargaze", "agent-transcripts", native)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, native+".jsonl")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func cursorHook(t *testing.T, n *Node, pane, event, conv string, extra map[string]any) {
	t.Helper()
	in := map[string]any{"conversation_id": conv, "session_id": conv, "hook_event_name": event}
	for k, v := range extra {
		in[k] = v
	}
	b, _ := json.Marshal(in)
	rep, ok := nodeclient.ParseCursorReport(event, b)
	if !ok {
		t.Fatalf("not a report: %s", b)
	}
	body, _ := json.Marshal(rep)
	if res := n.cursorHookKind(sockRequest{Kind: nodeclient.CursorHookKind, Input: body, Pane: pane}); res["ok"] != true {
		t.Fatalf("report refused: %v", res)
	}
}

func cursorPaneAgent(status, title string) (string, host.Agent) {
	a := host.Agent{Agent: cursorAgent, PaneID: cursorPane, AgentStatus: status, Cwd: cursorPaneCwd, Title: title}
	return otherSession(a), a
}

func paneItems(t *testing.T, n *Node, id string, a host.Agent) map[string]any {
	t.Helper()
	res, err, handled := n.cursorPaneCall(context.Background(), "session.items", id, a, json.RawMessage(`{"limit":50}`))
	if err != nil || !handled {
		t.Fatalf("items: %v %v", err, handled)
	}
	return res.(map[string]any)
}

// The hooks link the pane to its conversation: its items are the transcript's, text and tool steps, whether or not
// Cursor's history is switched on; the conversation's own row is left out of the list and the history.
func TestCursorPaneReadsTheHookedConversation(t *testing.T) {
	n, home := testNode(t)
	t.Setenv("PERSONA_CURSOR_HOME", "")
	root := filepath.Join(home, ".cursor")
	path := writeCursorPaneChat(t, root, cursorPaneCwd, cursorPaneConv, "Git Status Report", time.Now(),
		cursorLine("user", "<user_query>\nrun git status\n</user_query>"),
		cursorToolLine("Shell", map[string]any{"command": "git status", "working_directory": cursorPaneCwd}),
		cursorLine("assistant", "clean tree"), cursorTurnEnded)
	id, a := cursorPaneAgent(proto.StatusIdle, "Git Status Report")

	page := paneItems(t, n, id, a)
	if items := page["items"].([]proto.Item); len(items) != 1 || items[0].Kind != "notice" || !strings.HasPrefix(page["history"].(string), "cursor-pane:") {
		t.Fatalf("an unlinked pane (started by the person, no hooks) reads as a notice: %+v", page)
	}

	cursorHook(t, n, cursorPane, "sessionStart", cursorPaneConv, map[string]any{"transcript_path": nil})
	native, got, ok := n.cursorPaneLink(id, a)
	if !ok || native != cursorPaneConv || got != path {
		t.Fatalf("link = %q %q %v, want the transcript found by its id", native, got, ok)
	}
	items := paneItems(t, n, id, a)["items"].([]proto.Item)
	if len(items) != 3 || items[0].Text != "run git status" || items[1].Kind != "tool_use" || items[1].ToolName != "Shell" ||
		!strings.Contains(string(items[1].ToolInput), "git status") || items[2].Text != "clean tree" {
		t.Fatalf("items: %+v", items)
	}

	// The list: the pane's row is the conversation's, its stored row is not listed again, nor in the history.
	n.setCursorHistory(true)
	s := proto.Session{SessionID: id}
	seen, linked := map[string]bool{}, map[string]string{}
	n.decorateCursorPane(&s, id, a, seen, linked)
	n.cursorPanes.setLinked(linked)
	if !seen[cursorIDPrefix+cursorPaneConv] || s.Rev == 0 || s.LastText != "clean tree" || s.UpdatedAt.IsZero() {
		t.Fatalf("row %+v seen %v", s, seen)
	}
	for _, r := range n.cursorOfflineRows(seen) {
		if r.SessionID == cursorIDPrefix+cursorPaneConv {
			t.Fatal("the pane's conversation is listed twice")
		}
	}
	q, _ := sessionhistory.Parse(time.Now().Add(-24*time.Hour).Format(time.RFC3339Nano), "", "", 0, time.Now())
	for _, it := range n.cursorHistory(q, false, nil) {
		if it.V.Session.SessionID == cursorIDPrefix+cursorPaneConv {
			t.Fatal("the pane's conversation is in the history twice")
		}
	}

	// The switch off: the pane still reads its conversation (Persona shows that pane).
	n.setCursorHistory(false)
	if items := paneItems(t, n, id, a)["items"].([]proto.Item); len(items) != 3 {
		t.Fatalf("with the history switch off: %+v", items)
	}

	// /new in the pane: the next sessionStart moves the link.
	writeCursorPaneChat(t, root, cursorPaneCwd, cursorPaneOther, "Another", time.Now(), cursorLine("user", "<user_query>\nnext\n</user_query>"))
	cursorHook(t, n, cursorPane, "sessionStart", cursorPaneOther, nil)
	if native, _, _ := n.cursorPaneLink(id, a); native != cursorPaneOther {
		t.Fatalf("after /new: %q", native)
	}
	// A subagent's tool events do not move it.
	cursorHook(t, n, cursorPane, "beforeShellExecution", cursorPaneConv, map[string]any{"command": "ls"})
	if native, _, _ := n.cursorPaneLink(id, a); native != cursorPaneOther {
		t.Fatalf("a tool event of another conversation moved the link: %q", native)
	}
}

// A report from before Persona started Cursor again in the pane is an earlier Cursor's.
func TestCursorPaneIgnoresReportsFromBeforeTheLaunch(t *testing.T) {
	n, home := testNode(t)
	t.Setenv("PERSONA_CURSOR_HOME", "")
	writeCursorPaneChat(t, filepath.Join(home, ".cursor"), cursorPaneCwd, cursorPaneConv, "Old", time.Now(), cursorLine("user", "x"))
	cursorHook(t, n, cursorPane, "sessionStart", cursorPaneConv, nil)
	time.Sleep(2 * time.Millisecond)
	n.noteCursorLaunch(cursorPane, cursorPaneCwd, time.Now())
	id, a := cursorPaneAgent(proto.StatusIdle, "Something else")
	if native, _, ok := n.cursorPaneLink(id, a); ok {
		t.Fatalf("linked to the earlier Cursor's conversation %q", native)
	}
}

// Without hooks, a pane Persona started is linked only when exactly one conversation was created in its working
// directory after the start with the pane's title.
func TestCursorPaneGuessMustBeUnique(t *testing.T) {
	n, home := testNode(t)
	t.Setenv("PERSONA_CURSOR_HOME", "")
	root := filepath.Join(home, ".cursor")
	launched := time.Now().Add(-time.Minute)
	n.noteCursorLaunch(cursorPane, cursorPaneCwd, launched)
	// One from before the start with the same title, one after with another title: neither fits.
	writeCursorPaneChat(t, root, cursorPaneCwd, cursorPaneOther, "Go Superagent Review", launched.Add(-time.Hour), cursorLine("user", "old"))
	id, a := cursorPaneAgent(proto.StatusIdle, "Go Superagent Review")
	path := writeCursorPaneChat(t, root, cursorPaneCwd, cursorPaneConv, "Project Review Assistant", launched.Add(time.Second), cursorLine("user", "new"))
	if native, _, ok := n.cursorPaneLink(id, a); ok {
		t.Fatalf("guessed %q though no conversation fits", native)
	}

	// The pane's title now matches the new one: linked.
	n.cursorPanes.mu.Lock()
	delete(n.cursorPanes.guesses, cursorPane)
	n.cursorPanes.mu.Unlock()
	_, a = cursorPaneAgent(proto.StatusIdle, "Project Review Assistant")
	if native, got, ok := n.cursorPaneLink(id, a); !ok || native != cursorPaneConv || got != path {
		t.Fatalf("guess = %q %q %v", native, got, ok)
	}

	// A second fitting conversation makes it ambiguous: none.
	const third = "77777777-7777-4777-8777-777777777777"
	writeCursorPaneChat(t, root, cursorPaneCwd, third, "Project Review Assistant", launched.Add(2*time.Second), cursorLine("user", "twin"))
	n.cursorPanes.mu.Lock()
	delete(n.cursorPanes.guesses, cursorPane)
	n.cursorPanes.mu.Unlock()
	if native, _, ok := n.cursorPaneLink(id, a); ok {
		t.Fatalf("guessed %q among two candidates", native)
	}

	// A Cursor the person started (no start recorded) is never guessed.
	other := host.Agent{Agent: cursorAgent, PaneID: "w9:p1", Cwd: cursorPaneCwd, Title: "Project Review Assistant"}
	if native, _, ok := n.cursorPaneLink(otherSession(other), other); ok {
		t.Fatalf("guessed %q for a pane Persona did not start", native)
	}
}

// The status follows the reported turn: working from the prompt to its end even when the screen reads idle, idle
// after a stop or once the transcript ends the turn, and a blocked screen with no turn running is old words on it.
func TestCursorPaneStatusFollowsTheTurn(t *testing.T) {
	n, home := testNode(t)
	t.Setenv("PERSONA_CURSOR_HOME", "")
	path := writeCursorPaneChat(t, filepath.Join(home, ".cursor"), cursorPaneCwd, cursorPaneConv, "T", time.Now(),
		cursorLine("user", "<user_query>\nq\n</user_query>"))
	id, idle := cursorPaneAgent(proto.StatusIdle, "T")
	_, blocked := cursorPaneAgent(proto.StatusBlocked, "T")
	now := time.Now()

	if got := n.cursorStatus(id, idle, now); got != proto.StatusIdle {
		t.Fatalf("no hooks, an unlinked pane: %s", got)
	}
	cursorHook(t, n, cursorPane, "sessionStart", cursorPaneConv, nil)
	if got := n.cursorStatus(id, blocked, time.Now()); got != proto.StatusIdle {
		t.Fatalf("blocked with no turn running: %s", got)
	}
	cursorHook(t, n, cursorPane, "beforeSubmitPrompt", cursorPaneConv, nil)
	if got := n.cursorStatus(id, idle, time.Now()); got != proto.StatusWorking {
		t.Fatalf("a turn runs: %s", got)
	}
	if got := n.cursorStatus(id, blocked, time.Now()); got != proto.StatusBlocked {
		t.Fatalf("an approval within the turn: %s", got)
	}
	// The transcript ends the turn (an aborted turn has no stop): idle.
	time.Sleep(10 * time.Millisecond)
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	_, _ = f.WriteString(cursorTurnEnded + "\n")
	_ = f.Close()
	later := time.Now().Add(time.Second)
	_ = os.Chtimes(path, later, later)
	if got := n.cursorStatus(id, idle, time.Now()); got != proto.StatusIdle {
		t.Fatalf("after turn_ended: %s", got)
	}
	cursorHook(t, n, cursorPane, "beforeSubmitPrompt", cursorPaneConv, nil)
	cursorHook(t, n, cursorPane, "stop", cursorPaneConv, map[string]any{"status": "completed"})
	if got := n.cursorStatus(id, idle, time.Now()); got != proto.StatusIdle {
		t.Fatalf("after stop: %s", got)
	}
}

// Without hooks, a linked transcript written a moment ago that has not ended its turn reads as working.
func TestCursorPaneStatusFromTheTranscriptAlone(t *testing.T) {
	n, home := testNode(t)
	t.Setenv("PERSONA_CURSOR_HOME", "")
	n.noteCursorLaunch(cursorPane, cursorPaneCwd, time.Now().Add(-time.Minute))
	path := writeCursorPaneChat(t, filepath.Join(home, ".cursor"), cursorPaneCwd, cursorPaneConv, "T", time.Now(),
		cursorLine("user", "<user_query>\nq\n</user_query>"))
	id, idle := cursorPaneAgent(proto.StatusIdle, "T")
	if got := n.cursorStatus(id, idle, time.Now()); got != proto.StatusWorking {
		t.Fatalf("fresh unfinished transcript: %s", got)
	}
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	_, _ = f.WriteString(cursorTurnEnded + "\n")
	_ = f.Close()
	if got := n.cursorStatus(id, idle, time.Now()); got != proto.StatusIdle {
		t.Fatalf("ended transcript: %s", got)
	}
}

// Reports with a transcript outside Cursor's directory keep the link but not the path.
func TestCursorHookKindRejectsForeignPaths(t *testing.T) {
	n, _ := testNode(t)
	t.Setenv("PERSONA_CURSOR_HOME", "")
	cursorHook(t, n, cursorPane, "beforeShellExecution", cursorPaneConv, map[string]any{
		"transcript_path": "/etc/" + cursorPaneConv + ".jsonl", "command": "git status"})
	r, ok := n.cursorPanes.report(cursorPane)
	if !ok || r.path != "" || r.command != "git status" {
		t.Fatalf("report = %+v", r)
	}
	if got := n.cursorPaneCommand(cursorPane, time.Now()); got != "git status" {
		t.Fatalf("command = %q", got)
	}
	if res := n.cursorHookKind(sockRequest{Kind: nodeclient.CursorHookKind, Input: json.RawMessage(`{"event":"stop","conversation":"x"}`), Pane: cursorPane}); res["ok"] != false {
		t.Fatal("accepted a report without a conversation id")
	}
	if res := n.cursorHookKind(sockRequest{Kind: nodeclient.CursorHookKind, Input: json.RawMessage(`{"event":"stop","conversation":"` + cursorPaneConv + `"}`)}); res["ok"] != false {
		t.Fatal("accepted a report without a pane")
	}
}

// Recent stored rows read as idle, older ones offline.
func TestCursorRowIdleWhenRecent(t *testing.T) {
	now := time.Now()
	if r := cursorRowAt(cursorChat{ID: cursorIDPrefix + cursorPaneConv, Modified: now.Add(-71 * time.Hour)}, now); r.Status != proto.StatusIdle {
		t.Fatalf("71 hours: %s", r.Status)
	}
	if r := cursorRowAt(cursorChat{ID: cursorIDPrefix + cursorPaneConv, Modified: now.Add(-73 * time.Hour)}, now); r.Status != proto.StatusOffline {
		t.Fatalf("73 hours: %s", r.Status)
	}
}
