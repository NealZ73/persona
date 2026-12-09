package node

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nwverse/persona/server/internal/proto"
)

func TestCursorACPAutoApproveReadOnlyAndCLIConfigRules(t *testing.T) {
	home := t.TempDir()
	workDir := filepath.Join(home, "repo")
	if err := os.MkdirAll(filepath.Join(workDir, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	readme := filepath.Join(workDir, "README.md")
	if err := os.WriteFile(readme, []byte("# demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	outsideFile := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("outside\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	allowedOutsideDir := filepath.Join(t.TempDir(), "docs")
	if err := os.MkdirAll(allowedOutsideDir, 0o755); err != nil {
		t.Fatal(err)
	}
	allowedOutsideFile := filepath.Join(allowedOutsideDir, "guide.md")
	if err := os.WriteFile(allowedOutsideFile, []byte("guide\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cursorHome := filepath.Join(home, ".cursor")
	if err := os.MkdirAll(cursorHome, 0o755); err != nil {
		t.Fatal(err)
	}
	cliConfigPath := filepath.Join(cursorHome, "cli-config.json")
	origCfg := `{
  "approvalMode": "allowlist",
  "autoAcceptWebSearch": true,
  "permissions": {
    "allow": [
      "Shell(npm test)",
      "Shell(make *)",
      "Read(` + filepath.ToSlash(allowedOutsideDir) + `/**)",
      "Write(` + filepath.ToSlash(filepath.Join(workDir, "generated")) + `/**)",
      "WebFetch(domain:example.com)",
      "Mcp(myserver:lookup)"
    ],
    "deny": [
      "Shell(cat)",
      "Read(README.md)"
    ]
  }
}`
	if err := os.WriteFile(cliConfigPath, []byte(origCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	mustJSON := func(v any) json.RawMessage {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	cases := []struct {
		name      string
		mode      string
		toolName  string
		toolInput json.RawMessage
		want      bool
	}{
		// Strictly read-only Bash commands auto-approve in default mode.
		{"readonly git status", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "git status --short"}), true},
		{"readonly git log", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "git log -n 3 --oneline"}), true},
		{"readonly git branch", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "git branch --show-current"}), true},
		{"readonly chained cd+echo+git", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": `cd ` + workDir + ` && git status --short && echo "---" && git log -n 2 --oneline && echo "---" && git branch --show-current`}), true},
		{"cd outside cwd still cards", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": `cd ` + filepath.Dir(outsideFile) + ` && pwd`}), false},
		{"echo redirect still cards", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": `echo hi > out.txt`}), false},
		{"echo var expansion still cards", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": `echo "$HOME"`}), false},
		{"readonly pwd", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "pwd"}), true},
		{"readonly ls", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "ls -la pkg"}), true},
		// Deny rule in cli-config.json overrides built-in read-only default.
		{"denied cat by cli-config", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "cat pkg/a.go"}), false},
		{"denied README read by cli-config", proto.ModeDefault, "Read", mustJSON(map[string]string{"file_path": readme}), false},
		// Mutating or sensitive Bash commands still require a card in default mode.
		{"mutating bash", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "rm -rf pkg"}), false},
		{"redirect bash", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "echo hi > out.txt"}), false},
		{"npm run build not in allowlist", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "npm run build"}), false},
		// cli-config.json allowlist rules auto-approve matching commands/tools.
		{"cli-config Shell(npm test)", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "npm test -- --watch=false"}), true},
		{"cli-config Shell(make *)", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "make lint"}), true},
		{"cli-config compound all allowed", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "npm test && make lint"}), true},
		{"cli-config compound one unallowed", proto.ModeDefault, "Bash", mustJSON(map[string]string{"command": "npm test && rm -rf /tmp/x"}), false},
		{"cli-config Read outside allowed", proto.ModeDefault, "Read", mustJSON(map[string]string{"file_path": allowedOutsideFile}), true},
		{"cli-config Write allowed", proto.ModeDefault, "Write", mustJSON(map[string]string{"file_path": filepath.Join(workDir, "generated", "out.go")}), true},
		{"cli-config WebFetch allowed", proto.ModeDefault, "WebFetch", mustJSON(map[string]string{"url": "https://example.com/docs"}), true},
		{"cli-config WebFetch other denied", proto.ModeDefault, "WebFetch", mustJSON(map[string]string{"url": "https://other.invalid/docs"}), false},
		{"cli-config autoAcceptWebSearch", proto.ModeDefault, "WebSearch", mustJSON(map[string]string{"query": "golang"}), true},
		{"cli-config Mcp allowed", proto.ModeDefault, "mcp__myserver:lookup", mustJSON(map[string]string{"id": "1"}), true},
		// Workspace read/search auto-approve; outside-workspace read still cards.
		{"workspace read inside cwd", proto.ModeDefault, "Read", mustJSON(map[string]string{"file_path": filepath.Join(workDir, "pkg", "main.go")}), true},
		{"outside workspace read cards", proto.ModeDefault, "Read", mustJSON(map[string]string{"file_path": outsideFile}), false},
		{"workspace search inside cwd", proto.ModeDefault, "Search", mustJSON(map[string]string{"pattern": "foo", "path": workDir}), true},
		{"outside workspace search cards", proto.ModeDefault, "Search", mustJSON(map[string]string{"pattern": "foo", "path": filepath.Dir(outsideFile)}), false},
		// acceptEdits auto-approves Edit/Write, never Delete or mutating Bash.
		{"acceptEdits edit", "acceptEdits", "Edit", mustJSON(map[string]string{"file_path": filepath.Join(workDir, "pkg", "a.go")}), true},
		{"acceptEdits write", "acceptEdits", "Write", mustJSON(map[string]string{"file_path": filepath.Join(workDir, "pkg", "b.go")}), true},
		{"acceptEdits delete still cards", "acceptEdits", "Delete", mustJSON(map[string]string{"file_path": filepath.Join(workDir, "pkg", "a.go")}), false},
		{"acceptEdits mutating bash still cards", "acceptEdits", "Bash", mustJSON(map[string]string{"command": "rm -rf pkg"}), false},
		// bypassPermissions (and "bypass" alias) auto-approve everything.
		{"bypass mutating bash", proto.ModeBypass, "Bash", mustJSON(map[string]string{"command": "rm -rf pkg"}), true},
		{"bypass alias delete", "bypass", "Delete", mustJSON(map[string]string{"file_path": filepath.Join(workDir, "pkg", "a.go")}), true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := cursorACPAutoApprove(tc.mode, tc.toolName, tc.toolInput, workDir, home)
			if got != tc.want {
				t.Fatalf("cursorACPAutoApprove(%q, %q, %s) = %v, want %v", tc.mode, tc.toolName, string(tc.toolInput), got, tc.want)
			}
		})
	}

	// Verify ~/.cursor/cli-config.json was strictly read-only and never modified.
	afterCfg, err := os.ReadFile(cliConfigPath)
	if err != nil || string(afterCfg) != origCfg {
		t.Fatalf("cli-config.json modified! got=%q want=%q", string(afterCfg), origCfg)
	}
}

func TestCursorACPAlwaysKeysAndDeleteClassification(t *testing.T) {
	home := t.TempDir()
	workDir := filepath.Join(home, "project")
	pkgDir := filepath.Join(workDir, "pkg")
	if err := os.MkdirAll(pkgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	wantPkgScope := "/" + filepath.ToSlash(pkgDir) + "/**"

	// 1. Verify Delete is not misclassified as Edit when request_permission sends kind:"edit".
	toolName, toolInput, _, alwaysLabel := cursorACPMapTool(
		acpPermissionToolCall{
			ToolCallID: "del-1",
			Kind:       "edit",
			Title:      "Delete `" + filepath.Join(pkgDir, "note.txt") + "`",
		},
		&cursorACPToolCall{
			ToolCallID: "del-1",
			Kind:       "delete",
			RawInput:   json.RawMessage(`{"path":"` + filepath.ToSlash(filepath.Join(pkgDir, "note.txt")) + `"}`),
		},
	)
	if toolName != "Delete" {
		t.Fatalf("toolName = %q, want Delete (must not be misclassified as Edit)", toolName)
	}
	if !strings.Contains(alwaysLabel, "directory") {
		t.Fatalf("Delete alwaysLabel = %q, want directory-scoped label", alwaysLabel)
	}
	if got := cursorACPAlwaysKeys(toolName, toolInput, workDir, home, ""); !slices.Equal(got, []string{"tool:Delete(" + wantPkgScope + ")"}) {
		t.Fatalf("Delete AlwaysKeys = %v, want [tool:Delete(%s)]", got, wantPkgScope)
	}

	// 2. Edit and Write in the same directory share directory-scoped tool:Edit(//dir/**), including relative paths.
	editKeys := cursorACPAlwaysKeys("Edit", json.RawMessage(`{"file_path":"pkg/a.go"}`), workDir, home, "")
	writeKeys := cursorACPAlwaysKeys("Write", json.RawMessage(`{"file_path":"`+filepath.ToSlash(filepath.Join(pkgDir, "b.go"))+`"}`), workDir, home, "")
	wantEdit := []string{"tool:Edit(" + wantPkgScope + ")"}
	if !slices.Equal(editKeys, wantEdit) || !slices.Equal(writeKeys, wantEdit) {
		t.Fatalf("Edit/Write AlwaysKeys = %v / %v, want both %v", editKeys, writeKeys, wantEdit)
	}

	// 3. Read gets directory-scoped tool:Read(//dir/**).
	readKeys := cursorACPAlwaysKeys("Read", json.RawMessage(`{"file_path":"pkg/a.go"}`), workDir, home, "")
	if !slices.Equal(readKeys, []string{"tool:Read(" + wantPkgScope + ")"}) {
		t.Fatalf("Read AlwaysKeys = %v, want [tool:Read(%s)]", readKeys, wantPkgScope)
	}

	// 4. Bash gets tool:Bash outside Inbox, nil in Inbox.
	if got := cursorACPAlwaysKeys("Bash", json.RawMessage(`{"command":"npm run build"}`), workDir, home, ""); !slices.Equal(got, []string{"tool:Bash"}) {
		t.Fatalf("Bash AlwaysKeys = %v, want [tool:Bash]", got)
	}
	if got := cursorACPAlwaysKeys("Bash", json.RawMessage(`{"command":"npm run build"}`), workDir, home, originInbox); len(got) != 0 {
		t.Fatalf("Inbox Bash AlwaysKeys = %v, want nil", got)
	}

	// 5. Known unscoped tools (Search/Grep/Glob/WebFetch/WebSearch/mcp__*) keep tool:<Name> even with path input.
	for _, tool := range []string{"Search", "Grep", "Glob", "WebFetch", "WebSearch", "mcp__docs_search"} {
		got := cursorACPAlwaysKeys(tool, json.RawMessage(`{"path":"/tmp/work","pattern":"foo"}`), workDir, home, "")
		if !slices.Equal(got, []string{"tool:" + tool}) {
			t.Fatalf("%s with path input: AlwaysKeys = %v, want [tool:%s]", tool, got, tool)
		}
	}

	// 6. Unknown tools with path/command inputs still fail closed.
	if got := cursorACPAlwaysKeys("CustomDangerousTool", json.RawMessage(`{"path":"/tmp/work"}`), workDir, home, ""); len(got) != 0 {
		t.Fatalf("unknown tool with path input: AlwaysKeys = %v, want nil", got)
	}
}

func TestCursorACPPermissionModePersistenceResumeAndLoad(t *testing.T) {
	home := t.TempDir()
	workDir := filepath.Join(home, "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cursorHome := filepath.Join(home, ".cursor")
	if err := os.MkdirAll(cursorHome, 0o755); err != nil {
		t.Fatal(err)
	}
	traceFile := filepath.Join(t.TempDir(), "trace.jsonl")
	uuid := "eeee5555-5555-4555-8555-555555555555"
	wantSID := cursorIDPrefix + uuid
	useFakeCursorACP(t, cursorHome, "normal", uuid, traceFile)

	// Short idle timeout so worker is reclaimed and reloaded via session/load.
	origIdle := cursorACPIdleTimeout
	cursorACPIdleTimeout = 200 * time.Millisecond
	t.Cleanup(func() { cursorACPIdleTimeout = origIdle })

	n, _, asked, cleanup1 := setupCursorACPTestNode(t, home, func(ix proto.Interaction) proto.Resolution {
		yes := true
		return proto.Resolution{Allow: &yes}
	})

	// 1. Start with bypassPermissions: mutating RUN_PERM must auto-approve with 0 user cards!
	rawRes, err := nodeCall(t, n, "session.start", map[string]any{
		"cwd":             workDir,
		"launcher":        "cursor",
		"permission_mode": proto.ModeBypass,
		"prompt":          "RUN_PERM bypass-start",
	})
	if err != nil {
		t.Fatalf("session.start bypass: %v", err)
	}
	if !strings.Contains(string(rawRes), `"permission_mode":"bypassPermissions"`) {
		t.Fatalf("start row missing bypassPermissions: %s", string(rawRes))
	}
	waitCursorACPTrace(t, traceFile, "perm_response", 1)
	if len(*asked) != 0 {
		t.Fatalf("bypassPermissions start showed %d cards, want 0", len(*asked))
	}

	// Verify state was persisted in session dir (never in cli-config.json).
	st := readCursorACPState(filepath.Join(cursorHome, "acp-sessions", uuid))
	if st.PermissionMode != proto.ModeBypass {
		t.Fatalf("persisted PermissionMode = %q, want %q", st.PermissionMode, proto.ModeBypass)
	}

	// 2. Wait for idle reclaim, then send another RUN_PERM: session/load MUST preserve bypassPermissions (still 0 cards!).
	time.Sleep(450 * time.Millisecond)
	if _, err := nodeCall(t, n, "session.send", map[string]any{
		"session_id": wantSID,
		"text":       "RUN_PERM after-load",
	}); err != nil {
		t.Fatalf("session.send after load: %v", err)
	}
	waitCursorACPTrace(t, traceFile, "session/load", 1)
	waitCursorACPTrace(t, traceFile, "perm_response", 2)
	if len(*asked) != 0 {
		t.Fatalf("after session/load in bypassPermissions showed %d cards, want 0", len(*asked))
	}

	// 3. Stop the first node (simulating personad restart) and start a fresh Node;
	// verify persisted bypassPermissions is restored, then resume with explicit acceptEdits.
	cleanup1()
	n2, _, asked2, _ := setupCursorACPTestNode(t, home, func(ix proto.Interaction) proto.Resolution {
		yes := true
		return proto.Resolution{Allow: &yes}
	})
	// Before resume, sessions.list must already report persisted bypassPermissions (not reset to default!).
	deadline := time.Now().Add(3 * time.Second)
	foundPersisted := false
	for time.Now().Before(deadline) {
		raw, err := nodeCall(t, n2, "sessions.list", map[string]any{})
		if err == nil && strings.Contains(string(raw), wantSID) && strings.Contains(string(raw), `"permission_mode":"bypassPermissions"`) {
			foundPersisted = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !foundPersisted {
		raw, _ := nodeCall(t, n2, "sessions.list", map[string]any{})
		t.Fatalf("restarted node did not restore persisted bypassPermissions: %s", string(raw))
	}

	// Resume with explicit acceptEdits -> s.mode updates to acceptEdits and persists; mutating Bash now prompts (1 card).
	resumeRaw, err := nodeCall(t, n2, "session.start", map[string]any{
		"cwd":             workDir,
		"launcher":        "cursor",
		"resume_session_id": wantSID,
		"permission_mode": "acceptEdits",
		"prompt":          "RUN_PERM resumed-accept-edits",
	})
	if err != nil {
		t.Fatalf("session.start resume acceptEdits: %v", err)
	}
	if !strings.Contains(string(resumeRaw), `"permission_mode":"acceptEdits"`) {
		t.Fatalf("resumed row missing acceptEdits: %s", string(resumeRaw))
	}
	waitCursorACPTrace(t, traceFile, "perm_response", 3)
	if len(*asked2) != 1 {
		t.Fatalf("acceptEdits mutating bash showed %d cards, want 1", len(*asked2))
	}
	st2 := readCursorACPState(filepath.Join(cursorHome, "acp-sessions", uuid))
	if st2.PermissionMode != "acceptEdits" {
		t.Fatalf("persisted PermissionMode after resume = %q, want acceptEdits", st2.PermissionMode)
	}
}

// TestCursorACPRealLivePermissionsReadOnlyAndAlwaysAllow exercises the real `cursor-agent acp`
// binary end-to-end through Persona's Node + cursorACPBridge to verify:
//  1. A multi-tool read-only task in default mode pops 0 user cards (down from 3 before fix).
//  2. Clicking "Always allow" once on a non-read-only Bash command auto-approves a different
//     Bash command in the same session without mutating ~/.cursor/cli-config.json permissions.
func TestCursorACPRealLivePermissionsReadOnlyAndAlwaysAllow(t *testing.T) {
	if os.Getenv("PERSONA_REAL_CURSOR_ACP") == "" {
		t.Skip("set PERSONA_REAL_CURSOR_ACP=1 to run live cursor-agent acp permission verification")
	}
	realHome := userHome()
	t.Setenv("PERSONA_CURSOR_HOME", filepath.Join(realHome, ".cursor"))
	home := t.TempDir()
	if findCursorAgentExecutable() == "" {
		t.Skip("cursor-agent not installed")
	}
	cliConfigPath := filepath.Join(realHome, ".cursor", "cli-config.json")
	beforeCfg, err := os.ReadFile(cliConfigPath)
	if err != nil {
		t.Fatalf("read cli-config.json: %v", err)
	}
	var beforeMap map[string]json.RawMessage
	if err := json.Unmarshal(beforeCfg, &beforeMap); err != nil {
		t.Fatalf("parse before cli-config.json: %v", err)
	}

	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	workDir := filepath.Clean(filepath.Join(wd, "..", "..", ".."))
	var cardMu sync.Mutex
	remembered := map[string]bool{}
	userCards := []proto.Interaction{}
	autoAllowed := 0

	n, _, _, _ := setupCursorACPTestNode(t, home, func(ix proto.Interaction) proto.Resolution {
		cardMu.Lock()
		defer cardMu.Unlock()
		if ix.Kind == proto.IxPermission {
			for _, k := range ix.AlwaysKeys {
				if remembered[k] {
					autoAllowed++
					yes := true
					return proto.Resolution{Allow: &yes, Remembered: true}
				}
			}
			userCards = append(userCards, ix)
			for _, k := range ix.AlwaysKeys {
				remembered[k] = true
			}
			yes := true
			return proto.Resolution{Allow: &yes, Always: true}
		}
		return proto.Resolution{Dismiss: true}
	})

	liveCall := func(method string, params any) (json.RawMessage, error) {
		raw, err := json.Marshal(params)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		out, err := n.handle(ctx, method, raw)
		if err != nil {
			return nil, err
		}
		return json.Marshal(out)
	}

	// Phase 1: Simple read-only task in default mode (same task that popped 3 cards before fix).
	rawStart, err := liveCall("session.start", map[string]any{
		"cwd":             workDir,
		"launcher":        "cursor",
		"model":           "composer-2.5-fast",
		"permission_mode": "default",
		"prompt": "Do these read-only checks and end your reply with READONLY_DONE:\n" +
			"1. Read the first 10 lines of README.md and AGENTS.md\n" +
			"2. Find files matching *cursoracp* in server/internal/node\n" +
			"3. Search for handleACPPermission in server/internal/node\n" +
			"4. Run these read-only shell commands separately: `git status --short`, `git log -n 2 --oneline`, `git branch --show-current`, `ls server/internal/node/cursoracp*`\n" +
			"Do not modify any files.",
	})
	if err != nil {
		t.Fatalf("live session.start: %v", err)
	}
	var startRes struct {
		Session struct {
			SessionID string `json:"session_id"`
		} `json:"session"`
	}
	if err := json.Unmarshal(rawStart, &startRes); err != nil || startRes.Session.SessionID == "" {
		t.Fatalf("bad start response: %s (%v)", string(rawStart), err)
	}
	sid := startRes.Session.SessionID
	if uuid, ok := cursorACPUUIDFromID(sid); ok {
		t.Cleanup(func() { _ = os.RemoveAll(filepath.Join(cursorACPSessionsRoot(home), uuid)) })
	}

	waitDone := func(marker string) {
		deadline := time.Now().Add(90 * time.Second)
		for time.Now().Before(deadline) {
			raw, err := nodeCall(t, n, "session.items", map[string]any{"session_id": sid, "limit": 100})
			if err == nil {
				var page struct {
					Items []proto.Item `json:"items"`
				}
				if json.Unmarshal(raw, &page) == nil {
					found := false
					for _, it := range page.Items {
						if it.Role != "user" && strings.Contains(it.Text, marker) {
							found = true
							break
						}
					}
					if found {
						listRaw, _ := nodeCall(t, n, "sessions.list", map[string]any{})
						if !strings.Contains(string(listRaw), `"status":"working"`) && !strings.Contains(string(listRaw), `"status":"blocked"`) {
							return
						}
					}
				}
			}
			time.Sleep(400 * time.Millisecond)
		}
		raw, _ := nodeCall(t, n, "session.items", map[string]any{"session_id": sid, "limit": 100})
		t.Fatalf("timed out waiting for assistant %q: %s", marker, string(raw))
	}

	waitDone("READONLY_DONE")
	cardMu.Lock()
	readOnlyCards := len(userCards)
	cardMu.Unlock()
	t.Logf("Phase 1 (read-only task in default mode): userCards=%d", readOnlyCards)
	if readOnlyCards != 0 {
		t.Fatalf("read-only task popped %d user cards, want 0 (cards=%+v)", readOnlyCards, userCards)
	}

	// Phase 2: Two DIFFERENT non-read-only Bash commands; first pops 1 card (Always -> tool:Bash),
	// second is auto-approved by hub AlwaysKeys (0 new cards).
	if _, err := liveCall("session.send", map[string]any{
		"session_id": sid,
		"text":       `Run the shell command: python3 -c "print('FIRST_' + 'LIVE_91')" and include its stdout in your reply.`,
	}); err != nil {
		t.Fatalf("phase 2a send: %v", err)
	}
	waitDone("FIRST_LIVE_91")
	cardMu.Lock()
	cardsAfterFirst := len(userCards)
	firstKeys := []string(nil)
	if len(userCards) > 0 {
		firstKeys = slices.Clone(userCards[0].AlwaysKeys)
	}
	cardMu.Unlock()
	t.Logf("Phase 2a (first non-readonly bash): userCards=%d keys=%v", cardsAfterFirst, firstKeys)
	if cardsAfterFirst != 1 || !slices.Equal(firstKeys, []string{"tool:Bash"}) {
		t.Fatalf("Phase 2a: userCards=%d keys=%v, want 1 / [tool:Bash]", cardsAfterFirst, firstKeys)
	}

	if _, err := liveCall("session.send", map[string]any{
		"session_id": sid,
		"text":       `Now run a DIFFERENT shell command: python3 -c "print('SECOND_' + 'LIVE_92')" and include its stdout in your reply.`,
	}); err != nil {
		t.Fatalf("phase 2b send: %v", err)
	}
	waitDone("SECOND_LIVE_92")
	cardMu.Lock()
	cardsAfterSecond := len(userCards)
	auto2 := autoAllowed
	cardMu.Unlock()
	t.Logf("Phase 2b (different bash after Always): userCards=%d autoAllowed=%d", cardsAfterSecond, auto2)
	if cardsAfterSecond != 1 || auto2 < 1 {
		t.Fatalf("Phase 2b: userCards=%d autoAllowed=%d, want 1 / >=1", cardsAfterSecond, auto2)
	}

	// Verify ~/.cursor/cli-config.json permissions remained untouched.
	afterCfg, err := os.ReadFile(cliConfigPath)
	if err != nil {
		t.Fatalf("read after cli-config.json: %v", err)
	}
	var afterMap map[string]json.RawMessage
	if err := json.Unmarshal(afterCfg, &afterMap); err != nil {
		t.Fatalf("parse after cli-config.json: %v", err)
	}
	if string(beforeMap["permissions"]) != string(afterMap["permissions"]) {
		t.Fatalf("cli-config.json permissions mutated! before=%s after=%s", string(beforeMap["permissions"]), string(afterMap["permissions"]))
	}
}
