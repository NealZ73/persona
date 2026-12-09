package node

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nwverse/persona/server/internal/host"
	"github.com/nwverse/persona/server/internal/proto"
	"github.com/nwverse/persona/server/internal/rpc"
)

// TestCursorACPHelperProcess runs a deterministic fake `cursor-agent acp` JSON-RPC 2.0 server
// over stdio when GO_WANT_FAKE_CURSOR_ACP=1 is set. Scenarios are controlled via
// FAKE_CURSOR_ACP_SCENARIO and state is persisted into PERSONA_CURSOR_HOME/acp-sessions/.
func TestCursorACPHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_FAKE_CURSOR_ACP") != "1" {
		return
	}
	runFakeCursorACPServer()
	os.Exit(0)
}

type fakeACPState struct {
	UUID     string                   `json:"uuid"`
	Cwd      string                   `json:"cwd"`
	Model    string                   `json:"model"`
	Mode     string                   `json:"mode"`
	Effort   string                   `json:"effort"`
	History  []map[string]any         `json:"history"`
	Events   []map[string]any         `json:"events"`
}

func runFakeCursorACPServer() {
	scenario := os.Getenv("FAKE_CURSOR_ACP_SCENARIO")
	cursorHome := os.Getenv("PERSONA_CURSOR_HOME")
	traceFile := os.Getenv("FAKE_CURSOR_ACP_TRACE")

	if scenario == "unknown_subcommand" {
		_, _ = fmt.Fprintln(os.Stderr, "error: unknown command 'acp'")
		os.Exit(2)
	}
	if scenario == "handshake_crash" {
		_, _ = fmt.Fprintln(os.Stderr, "fatal: handshake crash")
		os.Exit(1)
	}

	// Capture startup argv/env/cwd into trace file.
	startupModel := ""
	for i := 0; i < len(os.Args)-1; i++ {
		if os.Args[i] == "--model" {
			startupModel = os.Args[i+1]
		}
	}
	cwd, _ := os.Getwd()
	appendCursorACPTrace(traceFile, map[string]any{
		"event":          "spawn",
		"cwd":            cwd,
		"model_flag":     startupModel,
		"herdr_pane_id":  os.Getenv("HERDR_PANE_ID"),
		"hc_terminal_id": os.Getenv("HC_TERMINAL_ID"),
		"tmux_pane":      os.Getenv("TMUX_PANE"),
	})

	enc := json.NewEncoder(os.Stdout)
	var writeMu sync.Mutex
	send := func(v any) {
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = enc.Encode(v)
	}

	pendingServerReq := make(map[int64]chan acpRPCMessage)
	var pendingMu sync.Mutex
	var nextSrvID int64 = 100

	callClient := func(method string, params any) acpRPCMessage {
		pendingMu.Lock()
		nextSrvID++
		id := nextSrvID
		ch := make(chan acpRPCMessage, 1)
		pendingServerReq[id] = ch
		pendingMu.Unlock()
		send(map[string]any{
			"jsonrpc": "2.0",
			"id":      id,
			"method":  method,
			"params":  params,
		})
		return <-ch
	}

	var curSession *fakeACPState
	var sessionMu sync.Mutex

	saveSession := func(st *fakeACPState) {
		if cursorHome == "" || st == nil || st.UUID == "" {
			return
		}
		dir := filepath.Join(cursorHome, "acp-sessions", st.UUID)
		_ = os.MkdirAll(dir, 0o755)
		meta, _ := json.Marshal(cursorACPMeta{SchemaVersion: 1, Cwd: st.Cwd, Title: "Fake ACP Chat"})
		_ = os.WriteFile(filepath.Join(dir, "meta.json"), meta, 0o600)
		raw, _ := json.Marshal(st)
		_ = os.WriteFile(filepath.Join(dir, "store.db"), raw, 0o600)
	}

	loadSession := func(uuid string) *fakeACPState {
		if cursorHome == "" {
			return nil
		}
		raw, err := os.ReadFile(filepath.Join(cursorHome, "acp-sessions", uuid, "store.db"))
		if err != nil {
			return nil
		}
		var st fakeACPState
		if json.Unmarshal(raw, &st) != nil {
			return nil
		}
		return &st
	}

	handleClientRequest := func(msg acpRPCMessage) {
		replyOK := func(res any) {
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "result": res})
		}
		replyErr := func(code int, message string) {
			send(map[string]any{"jsonrpc": "2.0", "id": msg.ID, "error": map[string]any{"code": code, "message": message}})
		}

		switch msg.Method {
		case "initialize":
			var p map[string]any
			_ = json.Unmarshal(msg.Params, &p)
			appendCursorACPTrace(traceFile, map[string]any{"event": "initialize", "params": p})
			replyOK(map[string]any{
				"protocolVersion": 1,
				"agentInfo":       map[string]any{"name": "cursor-agent-fake", "version": "1.0.0"},
				"agentCapabilities": map[string]any{
					"loadSession":        true,
					"promptCapabilities": map[string]any{"image": true},
				},
			})

		case "session/new":
			if scenario == "auth_required" {
				replyErr(-32000, "Authentication required. Please run 'cursor-agent login' first.")
				return
			}
			var p struct {
				Cwd string `json:"cwd"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			uuid := "11111111-2222-4333-8444-555555555555"
			if fixed := os.Getenv("FAKE_CURSOR_ACP_UUID"); fixed != "" {
				uuid = fixed
			}
			st := &fakeACPState{
				UUID:   uuid,
				Cwd:    p.Cwd,
				Model:  startupModel,
				Mode:   "agent",
				Effort: "medium",
			}
			sessionMu.Lock()
			curSession = st
			sessionMu.Unlock()
			saveSession(st)
			// Emit available_commands_update to verify bridge ignores it.
			send(map[string]any{
				"jsonrpc": "2.0",
				"method":  "session/update",
				"params": map[string]any{
					"sessionId": uuid,
					"update": map[string]any{
						"sessionUpdate":     "available_commands_update",
						"availableCommands": []map[string]any{{"name": "skill-1", "description": "noise"}},
					},
				},
			})
			replyOK(map[string]any{
				"sessionId": uuid,
				"modes":     map[string]any{"currentModeId": "agent"},
				"models":    map[string]any{"currentModelId": st.Model},
				"configOptions": []map[string]any{
					{
						"id":           "reasoning_effort",
						"name":         "Reasoning Effort",
						"category":     "thought_level",
						"type":         "select",
						"currentValue": "medium",
						"options": []map[string]any{
							{"value": "low", "name": "Low"},
							{"value": "medium", "name": "Medium"},
							{"value": "high", "name": "High"},
						},
					},
				},
			})

		case "session/load":
			if scenario == "auth_required" {
				replyErr(-32000, "Authentication required. Please run 'cursor-agent login' first.")
				return
			}
			var p struct {
				SessionID string `json:"sessionId"`
				Cwd       string `json:"cwd"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			st := loadSession(p.SessionID)
			if st == nil {
				st = &fakeACPState{UUID: p.SessionID, Cwd: p.Cwd, Mode: "agent"}
			}
			sessionMu.Lock()
			curSession = st
			sessionMu.Unlock()
			appendCursorACPTrace(traceFile, map[string]any{"event": "session/load", "sessionId": p.SessionID})
			// Replay history via session/update before returning.
			for _, ev := range st.History {
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": p.SessionID,
						"update":    ev,
					},
				})
			}
			replyOK(map[string]any{
				"modes":  map[string]any{"currentModeId": st.Mode},
				"models": map[string]any{"currentModelId": st.Model},
			})

		case "session/set_mode":
			var p struct {
				SessionID string `json:"sessionId"`
				ModeID    string `json:"modeId"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			appendCursorACPTrace(traceFile, map[string]any{"event": "session/set_mode", "modeId": p.ModeID})
			sessionMu.Lock()
			if curSession != nil {
				curSession.Mode = p.ModeID
				saveSession(curSession)
			}
			sessionMu.Unlock()
			replyOK(map[string]any{})

		case "session/set_model":
			var p struct {
				SessionID string `json:"sessionId"`
				ModelID   string `json:"modelId"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			appendCursorACPTrace(traceFile, map[string]any{"event": "session/set_model", "modelId": p.ModelID})
			sessionMu.Lock()
			if curSession != nil {
				curSession.Model = p.ModelID
				saveSession(curSession)
			}
			sessionMu.Unlock()
			replyOK(map[string]any{})

		case "session/set_config_option":
			var p struct {
				SessionID string `json:"sessionId"`
				ConfigID  string `json:"configId"`
				Value     string `json:"value"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			appendCursorACPTrace(traceFile, map[string]any{"event": "session/set_config_option", "configId": p.ConfigID, "value": p.Value})
			sessionMu.Lock()
			if curSession != nil {
				curSession.Effort = p.Value
				saveSession(curSession)
			}
			sessionMu.Unlock()
			replyOK(map[string]any{"configOptions": []any{}})

		case "session/prompt":
			var p struct {
				SessionID string `json:"sessionId"`
				Prompt    []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"prompt"`
			}
			_ = json.Unmarshal(msg.Params, &p)
			var text string
			for _, b := range p.Prompt {
				if b.Type == "text" {
					text += b.Text
				}
			}
			appendCursorACPTrace(traceFile, map[string]any{"event": "session/prompt", "text": text})
			sessionMu.Lock()
			st := curSession
			sessionMu.Unlock()
			if st != nil {
				st.History = append(st.History, map[string]any{
					"sessionUpdate": "user_message_chunk",
					"content":       map[string]any{"type": "text", "text": text},
				})
			}

			switch {
			case strings.Contains(text, "RUN_PERM"):
				// Emit tool_call + tool_call_update carrying rawInput.command, then
				// request_permission WITHOUT rawInput and with a newline in toolCallId.
				callID := "call-bash\nwith-newline"
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": p.SessionID,
						"update": map[string]any{
							"sessionUpdate": "tool_call",
							"toolCallId":    callID,
							"title":         "`git status --short`",
							"kind":          "execute",
							"status":        "pending",
							"rawInput":      map[string]any{"command": "git status --short"},
						},
					},
				})
				permResp := callClient("session/request_permission", map[string]any{
					"sessionId": p.SessionID,
					"toolCall": map[string]any{
						"toolCallId": callID,
						"title":      "`git status`",
						"kind":       "execute",
						"status":     "pending",
					},
					"options": []map[string]any{
						{"optionId": "allow-once", "name": "Allow Once", "kind": "allow_once"},
						{"optionId": "allow-always", "name": "Allow Always", "kind": "allow_always"},
						{"optionId": "reject-once", "name": "Reject", "kind": "reject_once"},
					},
				})
				appendCursorACPTrace(traceFile, map[string]any{"event": "perm_response", "result": permResp.Result})
				send(map[string]any{
					"jsonrpc": "2.0",
					"method":  "session/update",
					"params": map[string]any{
						"sessionId": p.SessionID,
						"update": map[string]any{
							"sessionUpdate": "tool_call_update",
							"toolCallId":    callID,
							"status":        "completed",
							"rawOutput":     map[string]any{"stdout": "M file.go"},
						},
					},
				})
				chunk := map[string]any{
					"sessionUpdate": "agent_message_chunk",
					"content":       map[string]any{"type": "text", "text": "perm-done"},
				}
				send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": p.SessionID, "update": chunk}})
				if st != nil {
					st.History = append(st.History, chunk)
				}

			case strings.Contains(text, "ASK_PRIMARY"):
				resp := callClient("_cursor/ask_question", map[string]any{
					"toolCallId": "ask-1",
					"title":      "Pick stack",
					"questions": []map[string]any{
						{
							"id":            "q1",
							"prompt":        "Which format?",
							"allowMultiple": true,
							"options": []map[string]any{
								{"id": "opt-json", "label": "JSON"},
								{"id": "opt-yaml", "label": "YAML"},
							},
						},
					},
				})
				appendCursorACPTrace(traceFile, map[string]any{"event": "ask_primary_response", "result": resp.Result})

			case strings.Contains(text, "ASK_FALLBACK"):
				resp := callClient("session/request_permission", map[string]any{
					"sessionId": p.SessionID,
					"toolCall": map[string]any{
						"toolCallId": "ask-fb-1",
						"title":      "Choose deploy target",
						"kind":       "other",
						"status":     "pending",
						"content": []map[string]any{
							{"type": "content", "content": map[string]any{"type": "text", "text": "Where to deploy?"}},
						},
					},
					"options": []map[string]any{
						{"optionId": "env-staging", "name": "Staging", "kind": "allow_once"},
						{"optionId": "env-prod", "name": "Production", "kind": "allow_once"},
						{"optionId": "__ask_question_skip__", "name": "Skip", "kind": "reject_once"},
					},
				})
				appendCursorACPTrace(traceFile, map[string]any{"event": "ask_fallback_response", "result": resp.Result})

			case strings.Contains(text, "CREATE_PLAN"):
				resp := callClient("_cursor/create_plan", map[string]any{
					"toolCallId": "plan-1",
					"name":       "Migrate DB",
					"overview":   "Switch to pooled connections",
					"plan":       "1. Add pool\n2. Run tests",
					"todos":      []map[string]any{{"id": "t1", "content": "Add pool", "status": "pending"}},
				})
				appendCursorACPTrace(traceFile, map[string]any{"event": "create_plan_response", "result": resp.Result})

			default:
				replyText := "echo:" + text
				chunk := map[string]any{
					"sessionUpdate": "agent_message_chunk",
					"content":       map[string]any{"type": "text", "text": replyText},
				}
				send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": map[string]any{"sessionId": p.SessionID, "update": chunk}})
				if st != nil {
					st.History = append(st.History, chunk)
				}
			}

			saveSession(st)
			replyOK(map[string]any{"stopReason": "end_turn"})
		}
	}

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var msg acpRPCMessage
		if json.Unmarshal([]byte(line), &msg) != nil {
			continue
		}
		if msg.Method != "" && len(msg.ID) > 0 && string(msg.ID) != "null" {
			go handleClientRequest(msg)
			continue
		}
		if msg.Method == "session/cancel" {
			appendCursorACPTrace(traceFile, map[string]any{"event": "session/cancel"})
			continue
		}
		if len(msg.ID) > 0 {
			var id int64
			if json.Unmarshal(msg.ID, &id) == nil {
				pendingMu.Lock()
				ch := pendingServerReq[id]
				delete(pendingServerReq, id)
				pendingMu.Unlock()
				if ch != nil {
					ch <- msg
				}
			}
		}
	}
}

func appendCursorACPTrace(path string, entry map[string]any) {
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	b, _ := json.Marshal(entry)
	_, _ = f.Write(append(b, '\n'))
}

func readCursorACPTrace(t *testing.T, path string) []map[string]any {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

func useFakeCursorACP(t *testing.T, cursorHome, scenario, uuid, traceFile string) {
	t.Helper()
	orig := cursorACPCommand
	t.Cleanup(func() { cursorACPCommand = orig })
	cursorACPCommand = func(ctx context.Context, model string) (*exec.Cmd, error) {
		args := []string{"-test.run=^TestCursorACPHelperProcess$", "--"}
		if model != "" {
			args = append(args, "--model", model)
		}
		args = append(args, "acp")
		cmd := exec.CommandContext(ctx, os.Args[0], args...)
		cmd.Env = append(os.Environ(),
			"GO_WANT_FAKE_CURSOR_ACP=1",
			"FAKE_CURSOR_ACP_SCENARIO="+scenario,
			"FAKE_CURSOR_ACP_UUID="+uuid,
			"FAKE_CURSOR_ACP_TRACE="+traceFile,
			"PERSONA_CURSOR_HOME="+cursorHome,
			"HERDR_PANE_ID=%99",
			"HC_TERMINAL_ID=hc-1",
			"TMUX_PANE=%77",
		)
		return cmd, nil
	}
}

// setupCursorACPTestNode wires a Node + RuntimeHost + in-process cursorACPBridge
// connected over net.Pipe(), with a controllable hub interaction handler.
func setupCursorACPTestNode(t *testing.T, home string, onAsk func(proto.Interaction) proto.Resolution) (*Node, *RuntimeHost, *[]proto.Interaction, context.CancelFunc) {
	t.Helper()
	n, _ := testNode(t)
	n.home = home
	n.logger = log.New(io.Discard, "", 0)
	n.runtimeSock = filepath.Join(t.TempDir(), "runtime.sock")
	n.setCursorHistory(false)

	var askedMu sync.Mutex
	var asked []proto.Interaction

	// Wire a fake hub RPC peer so Node.ask forwards interaction.create cards to onAsk.
	nodeEnd, hubEnd := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())

	hubPeer := rpc.New("h", hubEnd)
	hubPeer.OnRequest = func(_ context.Context, method string, params json.RawMessage) (any, error) {
		if method == "interaction.create" {
			var wrap struct {
				Interaction proto.Interaction `json:"interaction"`
			}
			if err := json.Unmarshal(params, &wrap); err != nil {
				return nil, err
			}
			ix := wrap.Interaction
			askedMu.Lock()
			asked = append(asked, ix)
			askedMu.Unlock()
			if onAsk != nil {
				return onAsk(ix), nil
			}
			return proto.Resolution{Dismiss: true}, nil
		}
		return map[string]any{"ok": true}, nil
	}
	go func() { _ = hubPeer.Serve(ctx, hubEnd) }()

	nodePeer := rpc.New("n", nodeEnd)
	nodePeer.OnRequest = n.handle
	go func() { _ = nodePeer.Serve(ctx, nodeEnd) }()
	n.peer = nodePeer

	rh := n.newRuntimeHost()
	n.runtimes = rh.reg
	n.runtimeHost = rh
	if err := rh.Listen(ctx); err != nil {
		cancel()
		t.Fatalf("RuntimeHost.Listen: %v", err)
	}
	rh.attach(n)
	rh.setCursorACPBridge(true)

	// Wait for cursor-acp bridge to complete runtime.hello.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if n.runtimes.connected(cursorACPRuntimeID) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !n.runtimes.connected(cursorACPRuntimeID) {
		cancel()
		t.Fatal("cursor-acp bridge did not connect")
	}

	cleanup := func() {
		rh.stopBridges()
		cancel()
		_ = nodeEnd.Close()
		_ = hubEnd.Close()
		rh.waitDone()
	}
	t.Cleanup(cleanup)
	return n, rh, &asked, cleanup
}

func waitCursorACPTrace(t *testing.T, traceFile, event string, minCount int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		entries := readCursorACPTrace(t, traceFile)
		count := 0
		for _, e := range entries {
			if e["event"] == event {
				count++
			}
		}
		if count >= minCount {
			return entries
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d %q events in trace %v", minCount, event, readCursorACPTrace(t, traceFile))
	return nil
}

func TestCursorACPStartEnvPermissionsAlwaysAllowAndRefusal(t *testing.T) {
	home := t.TempDir()
	cursorHome := filepath.Join(home, ".cursor")
	t.Setenv("PERSONA_CURSOR_HOME", cursorHome)
	if err := os.MkdirAll(cursorHome, 0o755); err != nil {
		t.Fatal(err)
	}
	// Create ~/.cursor/cli-config.json and verify it is NEVER modified by Always Allow.
	cliConfigPath := filepath.Join(cursorHome, "cli-config.json")
	origConfig := `{"permissions":{"allow":[],"deny":[]}}`
	if err := os.WriteFile(cliConfigPath, []byte(origConfig), 0o600); err != nil {
		t.Fatal(err)
	}

	workDir := filepath.Join(t.TempDir(), "myrepo")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatal(err)
	}
	traceFile := filepath.Join(t.TempDir(), "trace.jsonl")
	useFakeCursorACP(t, cursorHome, "normal", "aaaaaaaa-1111-4222-8333-444444444444", traceFile)

	// Simulate hub-side session AlwaysKeys memory (as fleet_ix.go alwaysAllowed/keepAlways does).
	var memMu sync.Mutex
	remembered := map[string]bool{}
	userCardsShown := 0
	permAction := "always" // switch to "deny" for second phase

	n, _, asked, _ := setupCursorACPTestNode(t, home, func(ix proto.Interaction) proto.Resolution {
		memMu.Lock()
		defer memMu.Unlock()
		if ix.Kind == proto.IxPermission {
			for _, k := range ix.AlwaysKeys {
				if remembered[k] {
					yes := true
					return proto.Resolution{Allow: &yes, Remembered: true}
				}
			}
			userCardsShown++
			if permAction == "always" {
				for _, k := range ix.AlwaysKeys {
					remembered[k] = true
				}
				yes := true
				return proto.Resolution{Allow: &yes, Always: true}
			}
			no := false
			return proto.Resolution{Allow: &no, Message: "Use rg instead"}
		}
		return proto.Resolution{Dismiss: true}
	})

	// 1. Start a new Cursor session with explicit concrete model and default permission mode.
	rawRes, err := nodeCall(t, n, "session.start", map[string]any{
		"cwd":             workDir,
		"launcher":        "cursor",
		"model":           "claude-4.5-sonnet-high",
		"permission_mode": "default",
		"prompt":          "RUN_PERM first",
	})
	if err != nil {
		t.Fatalf("session.start: %v", err)
	}
	var startRes struct {
		Session struct {
			SessionID string `json:"session_id"`
		} `json:"session"`
	}
	if err := json.Unmarshal(rawRes, &startRes); err != nil {
		t.Fatal(err)
	}
	wantSID := "cursor-cli-aaaaaaaa-1111-4222-8333-444444444444"
	if startRes.Session.SessionID != wantSID {
		t.Fatalf("session_id = %q, want %q (raw=%s)", startRes.Session.SessionID, wantSID, string(rawRes))
	}

	entries := waitCursorACPTrace(t, traceFile, "perm_response", 1)

	// Verify spawn env stripping, cmd.Dir == workDir, --model flag, and parameterizedModelPicker: true.
	var sawSpawn, sawInit bool
	for _, e := range entries {
		switch e["event"] {
		case "spawn":
			sawSpawn = true
			if e["cwd"] != workDir {
				t.Errorf("cmd.Dir = %v, want %q", e["cwd"], workDir)
			}
			if e["model_flag"] != "claude-4.5-sonnet-high" {
				t.Errorf("--model = %v, want claude-4.5-sonnet-high", e["model_flag"])
			}
			if e["herdr_pane_id"] != "" || e["hc_terminal_id"] != "" || e["tmux_pane"] != "" {
				t.Errorf("pane env vars were not stripped: %v", e)
			}
		case "initialize":
			sawInit = true
			params, _ := e["params"].(map[string]any)
			caps, _ := params["clientCapabilities"].(map[string]any)
			meta, _ := caps["_meta"].(map[string]any)
			if meta["parameterizedModelPicker"] != true {
				t.Errorf("parameterizedModelPicker = %v, want true", meta["parameterizedModelPicker"])
			}
		case "perm_response":
			resStr, _ := json.Marshal(e["result"])
			if !strings.Contains(string(resStr), `"optionId":"allow-once"`) {
				t.Errorf("ACP received %s, want allow-once (NEVER allow-always!)", string(resStr))
			}
		}
	}
	if !sawSpawn || !sawInit {
		t.Fatalf("missing spawn (%v) or initialize (%v) trace", sawSpawn, sawInit)
	}

	// Verify the permission card carried full command from prior tool_call, sanitized tool_use_id, and cursor-command AlwaysKey.
	if len(*asked) == 0 {
		t.Fatal("expected permission card")
	}
	card := (*asked)[0]
	if card.ToolName != "Bash" {
		t.Errorf("card.ToolName = %q, want Bash", card.ToolName)
	}
	if strings.Contains(card.ToolUseID, "\n") {
		t.Errorf("card.ToolUseID contains newline: %q", card.ToolUseID)
	}
	if !slices.Equal(card.AlwaysKeys, []string{"cursor-command:git status --short"}) {
		t.Errorf("card.AlwaysKeys = %v, want [cursor-command:git status --short]", card.AlwaysKeys)
	}

	// 2. Send the same command again: hub AlwaysKeys remembers it so userCardsShown stays 1,
	// and Cursor STILL receives allow-once while cli-config.json stays untouched.
	if _, err := nodeCall(t, n, "session.send", map[string]any{
		"session_id": wantSID,
		"text":       "RUN_PERM second",
	}); err != nil {
		t.Fatalf("second session.send: %v", err)
	}
	entries = waitCursorACPTrace(t, traceFile, "perm_response", 2)
	if userCardsShown != 1 {
		t.Errorf("userCardsShown = %d, want 1 (hub AlwaysKeys should auto-approve second identical command)", userCardsShown)
	}
	for _, e := range entries {
		if e["event"] == "perm_response" {
			resStr, _ := json.Marshal(e["result"])
			if strings.Contains(string(resStr), "allow-always") {
				t.Errorf("ACP must NEVER receive allow-always, got %s", string(resStr))
			}
		}
	}
	gotCfg, err := os.ReadFile(cliConfigPath)
	if err != nil || string(gotCfg) != origConfig {
		t.Fatalf("~/.cursor/cli-config.json was mutated! got=%q want=%q", string(gotCfg), origConfig)
	}

	// 3. Clear remembered memory and deny with a reason: verify reject-once AND refusal follow-up prompt.
	memMu.Lock()
	remembered = map[string]bool{}
	permAction = "deny"
	memMu.Unlock()

	if _, err := nodeCall(t, n, "session.send", map[string]any{
		"session_id": wantSID,
		"text":       "RUN_PERM third",
	}); err != nil {
		t.Fatalf("third session.send: %v", err)
	}
	// Expect 4 prompts total: first, second, third, and follow-up refusal explanation.
	entries = waitCursorACPTrace(t, traceFile, "session/prompt", 4)
	var sawRefusalPrompt, sawRejectOnce bool
	for _, e := range entries {
		if e["event"] == "session/prompt" && strings.Contains(fmt.Sprint(e["text"]), "Use rg instead") {
			sawRefusalPrompt = true
		}
		if e["event"] == "perm_response" {
			resStr, _ := json.Marshal(e["result"])
			if strings.Contains(string(resStr), `"optionId":"reject-once"`) {
				sawRejectOnce = true
			}
		}
	}
	if !sawRejectOnce {
		t.Error("expected reject-once sent to ACP on denial")
	}
	if !sawRefusalPrompt {
		t.Error("expected refusal explanation carried back to Agent in follow-up session/prompt")
	}
}

func TestCursorACPPlanAndAskQuestionCards(t *testing.T) {
	home := t.TempDir()
	cursorHome := filepath.Join(home, ".cursor")
	t.Setenv("PERSONA_CURSOR_HOME", cursorHome)
	workDir := t.TempDir()
	traceFile := filepath.Join(t.TempDir(), "trace.jsonl")
	useFakeCursorACP(t, cursorHome, "normal", "bbbbbbbb-1111-4222-8333-444444444444", traceFile)

	n, _, _, _ := setupCursorACPTestNode(t, home, func(ix proto.Interaction) proto.Resolution {
		switch ix.Kind {
		case proto.IxPlan:
			yes := true
			return proto.Resolution{Approve: &yes, Mode: proto.ModeDefault}
		case proto.IxQuestion:
			if len(ix.Questions) > 0 && ix.Questions[0].MultiSelect {
				return proto.Resolution{Answers: map[string]string{
					ix.Questions[0].Question: "JSON, YAML",
				}}
			}
			if len(ix.Questions) > 0 {
				return proto.Resolution{Answers: map[string]string{
					ix.Questions[0].Question: "Staging",
				}}
			}
		}
		return proto.Resolution{Dismiss: true}
	})

	rawRes, err := nodeCall(t, n, "session.start", map[string]any{
		"cwd":             workDir,
		"launcher":        "cursor",
		"permission_mode": "plan",
		"prompt":          "CREATE_PLAN",
	})
	if err != nil {
		t.Fatalf("session.start: %v", err)
	}
	var startRes struct {
		Session struct {
			SessionID string `json:"session_id"`
		} `json:"session"`
	}
	_ = json.Unmarshal(rawRes, &startRes)
	sid := startRes.Session.SessionID
	if sid == "" {
		t.Fatalf("empty session_id in %s", string(rawRes))
	}

	// 1. Verify _cursor/create_plan approved + switched mode out of plan.
	entries := waitCursorACPTrace(t, traceFile, "create_plan_response", 1)
	var sawAccepted, sawModeAgent bool
	for _, e := range entries {
		if e["event"] == "create_plan_response" {
			b, _ := json.Marshal(e["result"])
			if strings.Contains(string(b), `"outcome":"accepted"`) {
				sawAccepted = true
			}
		}
		if e["event"] == "session/set_mode" && e["modeId"] == "agent" {
			sawModeAgent = true
		}
	}
	if !sawAccepted || !sawModeAgent {
		t.Fatalf("create_plan accepted=%v set_mode(agent)=%v trace=%v", sawAccepted, sawModeAgent, entries)
	}

	// 2. Verify primary _cursor/ask_question (multi-select).
	if _, err := nodeCall(t, n, "session.send", map[string]any{
		"session_id": sid,
		"text":       "ASK_PRIMARY",
	}); err != nil {
		t.Fatalf("send ASK_PRIMARY: %v", err)
	}
	entries = waitCursorACPTrace(t, traceFile, "ask_primary_response", 1)
	var sawPrimary bool
	for _, e := range entries {
		if e["event"] == "ask_primary_response" {
			b, _ := json.Marshal(e["result"])
			if strings.Contains(string(b), `"opt-json"`) && strings.Contains(string(b), `"opt-yaml"`) {
				sawPrimary = true
			}
		}
	}
	if !sawPrimary {
		t.Fatalf("primary ask_question answer mismatch: %v", entries)
	}

	// 3. Verify fallback ask_question via request_permission (__ask_question_skip__).
	if _, err := nodeCall(t, n, "session.send", map[string]any{
		"session_id": sid,
		"text":       "ASK_FALLBACK",
	}); err != nil {
		t.Fatalf("send ASK_FALLBACK: %v", err)
	}
	entries = waitCursorACPTrace(t, traceFile, "ask_fallback_response", 1)
	var sawFallback bool
	for _, e := range entries {
		if e["event"] == "ask_fallback_response" {
			b, _ := json.Marshal(e["result"])
			if strings.Contains(string(b), `"optionId":"env-staging"`) {
				sawFallback = true
			}
		}
	}
	if !sawFallback {
		t.Fatalf("fallback ask_question answer mismatch: %v", entries)
	}

	// 4. Verify mid-session model & effort switch via session.modes.
	if _, err := nodeCall(t, n, "session.modes", map[string]any{
		"session_id": sid,
		"model":      "gpt-5.3-codex",
		"effort":     "high",
	}); err != nil {
		t.Fatalf("session.modes: %v", err)
	}
	entries = waitCursorACPTrace(t, traceFile, "session/set_config_option", 1)
	var sawSetModel, sawSetEffort bool
	for _, e := range entries {
		if e["event"] == "session/set_model" && e["modelId"] == "gpt-5.3-codex" {
			sawSetModel = true
		}
		if e["event"] == "session/set_config_option" && e["configId"] == "reasoning_effort" && e["value"] == "high" {
			sawSetEffort = true
		}
	}
	if !sawSetModel || !sawSetEffort {
		t.Fatalf("mid-session switch: set_model=%v set_config_option=%v trace=%v", sawSetModel, sawSetEffort, entries)
	}
}

func TestCursorACPIdleReclaimRecoveryHistoryAndLockGuard(t *testing.T) {
	home := t.TempDir()
	cursorHome := filepath.Join(home, ".cursor")
	t.Setenv("PERSONA_CURSOR_HOME", cursorHome)
	workDir := t.TempDir()
	traceFile := filepath.Join(t.TempDir(), "trace.jsonl")
	uuid := "cccccccc-1111-4222-8333-444444444444"
	useFakeCursorACP(t, cursorHome, "normal", uuid, traceFile)

	// Shorten idle timeout to test automatic reclamation and on-demand session/load recovery.
	origIdle := cursorACPIdleTimeout
	cursorACPIdleTimeout = 150 * time.Millisecond
	t.Cleanup(func() { cursorACPIdleTimeout = origIdle })

	n, _, _, _ := setupCursorACPTestNode(t, home, nil)

	rawRes, err := nodeCall(t, n, "session.start", map[string]any{
		"cwd":      workDir,
		"launcher": "cursor",
		"prompt":   "hello before idle",
	})
	if err != nil {
		t.Fatalf("session.start: %v", err)
	}
	var startRes struct {
		Session struct {
			SessionID string `json:"session_id"`
		} `json:"session"`
	}
	_ = json.Unmarshal(rawRes, &startRes)
	sid := startRes.Session.SessionID
	if sid == "" {
		t.Fatalf("empty session_id in %s", string(rawRes))
	}
	waitCursorACPTrace(t, traceFile, "session/prompt", 1)

	// Wait for idle reclamation to terminate the first subprocess.
	time.Sleep(400 * time.Millisecond)

	// Now send a follow-up message: bridge must spawn a fresh subprocess and call session/load!
	if _, err := nodeCall(t, n, "session.send", map[string]any{
		"session_id": sid,
		"text":       "hello after recovery",
	}); err != nil {
		t.Fatalf("session.send after idle reclaim: %v", err)
	}
	entries := waitCursorACPTrace(t, traceFile, "session/load", 1)
	waitCursorACPTrace(t, traceFile, "session/prompt", 2)
	spawnCount := 0
	for _, e := range entries {
		if e["event"] == "spawn" {
			spawnCount++
		}
	}
	if spawnCount < 2 {
		t.Fatalf("expected >= 2 spawns across idle reclaim + recovery, got %d", spawnCount)
	}

	// Verify session.items contains replayed history + new message, and NO available_commands_update noise.
	itemsRaw, err := nodeCall(t, n, "session.items", map[string]any{
		"session_id": sid,
		"limit":      50,
	})
	if err != nil {
		t.Fatalf("session.items: %v", err)
	}
	if !strings.Contains(string(itemsRaw), "hello before idle") || !strings.Contains(string(itemsRaw), "hello after recovery") {
		t.Errorf("session.items missing replayed/new messages: %s", string(itemsRaw))
	}
	if strings.Contains(string(itemsRaw), "skill-1") {
		t.Errorf("available_commands_update leaked into items: %s", string(itemsRaw))
	}

	// Verify external process open guard refuses opening a session held by another PID.
	time.Sleep(350 * time.Millisecond) // allow idle reclaim again
	restoreExt := setCursorACPExternalOpen(func(_ string, _ int) (int, bool) { return 42424, true })
	t.Cleanup(restoreExt)

	if _, err := nodeCall(t, n, "session.send", map[string]any{
		"session_id": sid,
		"text":       "should be refused",
	}); err == nil || !strings.Contains(err.Error(), "already open") {
		t.Fatalf("expected open-elsewhere refusal when external PID holds store.db, got err=%v", err)
	}
	restoreExt()

	// Verify advisory .persona-acp.lock also prevents two Persona processes from opening the same session.
	sessionDir := filepath.Join(cursorHome, "acp-sessions", uuid)
	extLock, err := acquireCursorACPSessionLock(sessionDir)
	if err != nil {
		t.Fatalf("acquireCursorACPSessionLock: %v", err)
	}
	if _, err := nodeCall(t, n, "session.send", map[string]any{
		"session_id": sid,
		"text":       "should be refused by flock",
	}); err == nil || !strings.Contains(err.Error(), "already open") {
		extLock.Release()
		t.Fatalf("expected flock open-elsewhere refusal, got err=%v", err)
	}
	extLock.Release()

	// Verify scanning ~/.cursor/acp-sessions/ works for sessions.history too (even for old sessions).
	oldUUID := "dddddddd-1111-4222-8333-444444444444"
	oldDir := filepath.Join(cursorHome, "acp-sessions", oldUUID)
	if err := os.MkdirAll(oldDir, 0o755); err != nil {
		t.Fatal(err)
	}
	meta, _ := json.Marshal(cursorACPMeta{SchemaVersion: 1, Cwd: workDir, Title: "Ancient ACP Chat"})
	_ = os.WriteFile(filepath.Join(oldDir, "meta.json"), meta, 0o600)
	_ = os.WriteFile(filepath.Join(oldDir, "store.db"), []byte("{}"), 0o600)
	oldTime := time.Now().Add(-30 * 24 * time.Hour)
	_ = os.Chtimes(filepath.Join(oldDir, "meta.json"), oldTime, oldTime)
	_ = os.Chtimes(filepath.Join(oldDir, "store.db"), oldTime, oldTime)

	histRaw, err := nodeCall(t, n, "sessions.history", map[string]any{
		"since": time.Now().Add(-60 * 24 * time.Hour).UTC().Format(time.RFC3339),
		"limit": 50,
	})
	if err != nil {
		t.Fatalf("sessions.history: %v", err)
	}
	if !strings.Contains(string(histRaw), "cursor-cli-"+oldUUID) {
		t.Fatalf("sessions.history did not include old ACP session: %s", string(histRaw))
	}
}

func TestCursorACPRoutingFallbackToggleAndAuthError(t *testing.T) {
	home := t.TempDir()
	cursorHome := filepath.Join(home, ".cursor")
	t.Setenv("PERSONA_CURSOR_HOME", cursorHome)
	workDir := t.TempDir()
	traceFile := filepath.Join(t.TempDir(), "trace.jsonl")

	// 1. Auth required (-32000) MUST NOT fall back to terminal; must tell user to run `cursor-agent login`.
	useFakeCursorACP(t, cursorHome, "auth_required", "eeeeeeee-1111-4222-8333-444444444444", traceFile)
	n, _, _, _ := setupCursorACPTestNode(t, home, nil)

	_, err := nodeCall(t, n, "session.start", map[string]any{
		"cwd":      workDir,
		"launcher": "cursor",
		"prompt":   "hi",
	})
	if err == nil || !strings.Contains(err.Error(), "cursor-agent login") {
		t.Fatalf("auth_required error = %v, want message mentioning 'cursor-agent login'", err)
	}

	// 2. Handshake failure with NO local terminal engine available MUST return a clear error.
	useFakeCursorACP(t, cursorHome, "unknown_subcommand", "ffffffff-1111-4222-8333-444444444444", traceFile)
	n.hosts = nil
	_, err = nodeCall(t, n, "session.start", map[string]any{
		"cwd":      workDir,
		"launcher": "cursor",
		"prompt":   "hi",
	})
	if err == nil || !strings.Contains(err.Error(), "no local terminal engine") {
		t.Fatalf("unavailable without terminal err = %v, want clear error mentioning no local terminal engine", err)
	}

	// 2b. Handshake failure WITH a local terminal engine available MUST automatically fall back to terminal (handled=false).
	n.hosts = host.NewRegistry(&fakeTakeoverLauncherHost{kind: host.Herdr})
	if _, fallbackErr, handled := n.tryStartCursorACP(context.Background(), "", "", "", "cursor", "", runtimeStartParams{Cwd: workDir}); handled || fallbackErr != nil {
		t.Fatalf("unavailable with terminal engine: handled=%v err=%v, want handled=false err=nil", handled, fallbackErr)
	}

	// 2c. Auth required WITH a local terminal engine available MUST NOT fall back to terminal!
	useFakeCursorACP(t, cursorHome, "auth_required", "eeeeeeee-1111-4222-8333-444444444444", traceFile)
	if _, authErr, handled := n.tryStartCursorACP(context.Background(), "", "", "", "cursor", "", runtimeStartParams{Cwd: workDir}); !handled || authErr == nil || !strings.Contains(authErr.Error(), "cursor-agent login") {
		t.Fatalf("auth_required with terminal engine: handled=%v err=%v, want handled=true + cursor-agent login error", handled, authErr)
	}

	// 3. node.configure {"cursor_acp": false} turns off ACP default and routes to terminal path.
	if _, err := nodeCall(t, n, "node.configure", map[string]any{"cursor_acp": false}); err != nil {
		t.Fatalf("node.configure cursor_acp=false: %v", err)
	}
	if n.cursorACPEnabled() {
		t.Fatal("expected cursorACPEnabled() == false after node.configure")
	}
	if _, _, handled := n.tryStartCursorACP(context.Background(), "", "", "", "cursor", "", runtimeStartParams{Cwd: workDir}); handled {
		t.Fatal("expected tryStartCursorACP handled=false when cursor_acp=false")
	}

	// 4. Re-enable ACP and confirm existing terminal pane (in_pane / adoptedPane) still stays in terminal.
	if _, err := nodeCall(t, n, "node.configure", map[string]any{"cursor_acp": true}); err != nil {
		t.Fatalf("node.configure cursor_acp=true: %v", err)
	}
	if _, _, handled := n.tryStartCursorACP(context.Background(), "", "%12", "", "cursor", "", runtimeStartParams{Cwd: workDir}); handled {
		t.Fatal("expected tryStartCursorACP handled=false when in_pane is set")
	}
	adoptedCtx := withAdoptedPane(context.Background(), &host.Created{}, nil)
	if _, _, handled := n.tryStartCursorACP(adoptedCtx, "", "", "", "cursor", "", runtimeStartParams{Cwd: workDir}); handled {
		t.Fatal("expected tryStartCursorACP handled=false when adoptedPane is set")
	}
}

// TestCursorACPRealLive exercises the real `cursor-agent acp` binary on the host machine:
// new session -> tool permission card -> Always allow (hub memory, no cli-config.json edit)
// -> same command auto-allowed without prompting user -> subprocess exit -> session/load recovery.
// Skipped unless PERSONA_REAL_CURSOR_ACP=1 is set.
func TestCursorACPRealLive(t *testing.T) {
	if os.Getenv("PERSONA_REAL_CURSOR_ACP") != "1" {
		t.Skip("set PERSONA_REAL_CURSOR_ACP=1 to run live cursor-agent acp verification")
	}
	realHome := userHome()
	t.Setenv("PERSONA_CURSOR_HOME", filepath.Join(realHome, ".cursor"))
	home := t.TempDir()
	workDir := t.TempDir()
	cliConfigPath := filepath.Join(realHome, ".cursor", "cli-config.json")
	origCfg, origCfgErr := os.ReadFile(cliConfigPath)

	var mu sync.Mutex
	remembered := map[string]bool{}
	userCardsShown := 0
	autoAllowed := 0
	var cardLog []string

	n, rh, _, _ := setupCursorACPTestNode(t, home, func(ix proto.Interaction) proto.Resolution {
		mu.Lock()
		defer mu.Unlock()
		if ix.Kind == proto.IxPermission {
			for _, k := range ix.AlwaysKeys {
				if remembered[k] {
					autoAllowed++
					cardLog = append(cardLog, fmt.Sprintf("auto-allowed tool=%s keys=%v", ix.ToolName, ix.AlwaysKeys))
					yes := true
					return proto.Resolution{Allow: &yes, Remembered: true}
				}
			}
			userCardsShown++
			for _, k := range ix.AlwaysKeys {
				remembered[k] = true
			}
			cardLog = append(cardLog, fmt.Sprintf("user-card #%d tool=%s input=%s keys=%v", userCardsShown, ix.ToolName, string(ix.ToolInput), ix.AlwaysKeys))
			yes := true
			return proto.Resolution{Allow: &yes, Always: true}
		}
		return proto.Resolution{Dismiss: true}
	})
	_ = rh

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

	// Use a deterministic command outside standard allowlists.
	probeCmd := "python3 -c \"print('ACP_LIVE_TOKEN_9481')\""

	// Step 1: Start a new Cursor ACP session in default mode and trigger approval + Always Allow.
	rawStart, err := liveCall("session.start", map[string]any{
		"cwd":             workDir,
		"launcher":        "cursor",
		"model":           "composer-2.5-fast",
		"permission_mode": "default",
		"prompt":          "Run this exact shell command once and reply with its exact stdout: " + probeCmd,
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
		t.Fatalf("bad live start response: %s (%v)", string(rawStart), err)
	}
	sid := startRes.Session.SessionID
	t.Logf("started live ACP session: %s", sid)
	if uuid, ok := cursorACPUUIDFromID(sid); ok {
		t.Cleanup(func() {
			_ = os.RemoveAll(filepath.Join(cursorACPSessionsRoot(home), uuid))
		})
	}

	waitLiveTurnDone := func(wantSubstr string, timeout time.Duration) string {
		deadline := time.Now().Add(timeout)
		for time.Now().Before(deadline) {
			raw, err := nodeCall(t, n, "session.items", map[string]any{"session_id": sid, "limit": 100})
			if err == nil && strings.Contains(string(raw), wantSubstr) {
				// Also wait until status is no longer working.
				listRaw, _ := nodeCall(t, n, "sessions.list", map[string]any{})
				if !strings.Contains(string(listRaw), `"status":"working"`) && !strings.Contains(string(listRaw), `"status":"blocked"`) {
					return string(raw)
				}
			}
			time.Sleep(500 * time.Millisecond)
		}
		raw, _ := nodeCall(t, n, "session.items", map[string]any{"session_id": sid, "limit": 100})
		t.Fatalf("timed out waiting for %q in live items: %s", wantSubstr, string(raw))
		return ""
	}

	items1 := waitLiveTurnDone("ACP_LIVE_TOKEN_9481", 90*time.Second)
	t.Logf("step 1 completed; cards=%v", cardLog)
	if userCardsShown < 1 {
		t.Fatalf("expected at least 1 permission card on first run, got %d (items=%s)", userCardsShown, items1)
	}
	cardsAfterStep1 := userCardsShown

	// Step 2: Run the exact same shell command again; hub AlwaysKeys must auto-approve without showing a new user card.
	if _, err := liveCall("session.send", map[string]any{
		"session_id": sid,
		"text":       "Run the exact same shell command one more time and then reply with SECOND_RUN_OK: " + probeCmd,
	}); err != nil {
		t.Fatalf("live step 2 session.send: %v", err)
	}
	waitLiveTurnDone("SECOND_RUN_OK", 90*time.Second)
	mu.Lock()
	cardsAfterStep2 := userCardsShown
	autoCount := autoAllowed
	logCopy := slices.Clone(cardLog)
	mu.Unlock()
	t.Logf("step 2 completed; userCardsShown=%d->%d autoAllowed=%d log=%v", cardsAfterStep1, cardsAfterStep2, autoCount, logCopy)
	if cardsAfterStep2 != cardsAfterStep1 || autoCount < 1 {
		t.Fatalf("expected same command to be auto-allowed by hub memory without new user card: before=%d after=%d autoAllowed=%d log=%v", cardsAfterStep1, cardsAfterStep2, autoCount, logCopy)
	}

	// Verify ~/.cursor/cli-config.json permissions were NOT modified by Always Allow
	// (cursor-agent itself may refresh serverConfigCache/model metadata on startup).
	if origCfgErr == nil {
		afterCfg, err := os.ReadFile(cliConfigPath)
		if err != nil {
			t.Fatalf("read cli-config.json after test: %v", err)
		}
		var beforeMap, afterMap map[string]json.RawMessage
		if json.Unmarshal(origCfg, &beforeMap) == nil && json.Unmarshal(afterCfg, &afterMap) == nil {
			if string(beforeMap["permissions"]) != string(afterMap["permissions"]) {
				t.Fatalf("~/.cursor/cli-config.json permissions mutated! before=%s after=%s", beforeMap["permissions"], afterMap["permissions"])
			}
			var changedKeys []string
			for k, v := range afterMap {
				if string(beforeMap[k]) != string(v) {
					changedKeys = append(changedKeys, k)
				}
			}
			t.Logf("cli-config.json permissions unchanged (%s); other keys touched by cursor-agent startup=%v", string(afterMap["permissions"]), changedKeys)
		} else if string(afterCfg) != string(origCfg) {
			t.Fatalf("~/.cursor/cli-config.json changed unexpectedly")
		}
	}

	// Step 3: Close / exit the subprocess via session.close, then recover on demand via session/load!
	if _, err := liveCall("session.close", map[string]any{"session_id": sid}); err != nil {
		t.Fatalf("live session.close: %v", err)
	}
	time.Sleep(500 * time.Millisecond)

	if _, err := liveCall("session.send", map[string]any{
		"session_id": sid,
		"text":       "Without running any tools, what was the exact ACP_LIVE_TOKEN_* string from our earlier command? Reply with RECOVERED_OK and that token.",
	}); err != nil {
		t.Fatalf("live step 3 session.send after close: %v", err)
	}
	items3 := waitLiveTurnDone("RECOVERED_OK", 90*time.Second)
	if !strings.Contains(items3, "ACP_LIVE_TOKEN_9481") {
		t.Fatalf("recovered session did not recall earlier context: %s", items3)
	}
	t.Logf("step 3 recovery succeeded! session/load restored full history and replied with RECOVERED_OK + ACP_LIVE_TOKEN_9481")
}
