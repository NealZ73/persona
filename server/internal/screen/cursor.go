package screen

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/nwverse/persona/server/internal/lazyre"
)

// The Cursor CLI's approval box (cursor-agent 2026.12, testdata/cursor-*.txt): under a rule, the call it asks about,
// a question, an optional reason and letter-key options, the selected one behind an arrow:
//
//	$  git status in .
//
//	Run this command?
//	Not in allowlist: git status
//	 → Run (once) (y)
//	   Add Shell(git status) to allowlist? (tab)
//	   Run Everything (shift+tab)
//	   Skip & tell the agent what to do instead (esc or n)
//
// It has no numbers and its cursor is an arrow, so the generic dialog reader (ParseDialog) does not see it.

// Roles of a Cursor approval option, from its key.
const (
	CursorAllow   = "allow"   // (y): run once
	CursorAlways  = "always"  // (tab): add the call to the allowlist and run
	CursorAll     = "all"     // (shift+tab): run everything from now on
	CursorDecline = "decline" // (esc or n): skip and say what to do instead
)

// CursorOption is one option of a Cursor approval: its label, the key that picks it and its role.
type CursorOption struct {
	Label string
	Key   string
	Role  string
}

// CursorApproval is a Cursor approval box read off the screen.
type CursorApproval struct {
	Kind     string // "shell", "write", "mcp" or "" for another question
	Question string // "Run this command?"
	Command  string // the call it is about, as the box shows it (long ones are cut)
	Detail   string // the lines between the question and the options ("Not in allowlist: …")
	Options  []CursorOption
	// Rev identifies this box: the same question about the same call reads the same Rev wherever the arrow is.
	Rev string
}

// Option is the option of a role, nil when the box has none.
func (a *CursorApproval) Option(role string) *CursorOption {
	for i := range a.Options {
		if a.Options[i].Role == role {
			return &a.Options[i]
		}
	}
	return nil
}

var (
	cursorOptionRE   = lazyre.New(`^\s*(?:→\s*)?(\S.*?)\s+\(([a-z+]+(?: or [a-z+]+)*)\)\s*$`)
	cursorCallRE     = lazyre.New(`^\s*\$\s+(.+?)\s+in\s+\S.*$`)
	cursorRuleRE     = lazyre.New(`^\s*[─━]{8,}\s*$`)
	cursorAllowlistR = lazyre.New(`^\s*Not in allowlist:\s*(.+?)\s*$`)
)

// cursorKey is the key an option's "(…)" names, as the node presses it: a single letter when it offers one ("esc or
// n" is n), else its first word.
func cursorKey(keys string) string {
	parts := strings.Split(keys, " or ")
	for _, p := range parts {
		if len(p) == 1 {
			return p
		}
	}
	if parts[0] == "esc" {
		return "escape"
	}
	return parts[0]
}

func cursorRole(key string) string {
	switch key {
	case "y":
		return CursorAllow
	case "tab":
		return CursorAlways
	case "shift+tab":
		return CursorAll
	case "n", "escape":
		return CursorDecline
	}
	return ""
}

// ReadCursorApproval reads the approval box at the bottom of a Cursor screen (plain text, Plain applied), nil when
// none is there: the options must be the screen's last lines, with an allow (y) and a decline (n) among them, under a
// question.
func ReadCursorApproval(text string) *CursorApproval {
	lines := strings.Split(strings.ReplaceAll(Plain(text), "\r", ""), "\n")
	for len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) == "" {
		lines = lines[:len(lines)-1]
	}
	end := len(lines)
	start := end
	var opts []CursorOption
	for start > 0 {
		m := cursorOptionRE.FindStringSubmatch(lines[start-1])
		if m == nil {
			break
		}
		key := cursorKey(m[2])
		opts = append([]CursorOption{{Label: strings.TrimSpace(m[1]), Key: key, Role: cursorRole(key)}}, opts...)
		start--
	}
	if len(opts) < 2 {
		return nil
	}
	a := &CursorApproval{Options: opts}
	if a.Option(CursorAllow) == nil || a.Option(CursorDecline) == nil {
		return nil
	}
	q := -1
	for i := start - 1; i >= 0 && i >= start-6; i-- {
		if t := strings.TrimSpace(lines[i]); strings.HasSuffix(t, "?") {
			q = i
			break
		}
	}
	if q < 0 {
		return nil
	}
	a.Question = strings.TrimSpace(lines[q])
	var detail []string
	for _, l := range lines[q+1 : start] {
		if t := strings.TrimSpace(l); t != "" {
			detail = append(detail, t)
			if m := cursorAllowlistR.FindStringSubmatch(t); m != nil && a.Command == "" {
				a.Command = m[1]
			}
		}
	}
	a.Detail = strings.Join(detail, "\n")
	// The call it is about: the lines between the rule above the box and the question.
	var head []string
	for i := q - 1; i >= 0 && i >= q-8; i-- {
		if cursorRuleRE.MatchString(lines[i]) {
			break
		}
		if t := strings.TrimSpace(lines[i]); t != "" {
			head = append([]string{t}, head...)
		}
	}
	if len(head) > 0 {
		if m := cursorCallRE.FindStringSubmatch(head[0]); m != nil {
			a.Command = m[1] // the box's own line beats the allowlist's wording
		} else if a.Command == "" {
			a.Command = strings.Join(head, "\n")
		}
	}
	lq := strings.ToLower(a.Question)
	switch {
	case strings.Contains(lq, "command"):
		a.Kind = "shell"
	case strings.Contains(lq, "file"):
		a.Kind = "write"
	case strings.Contains(lq, "mcp") || strings.Contains(lq, "tool"):
		a.Kind = "mcp"
	}
	h := sha256.New()
	h.Write([]byte(a.Question + "\x00" + a.Command + "\x00" + a.Detail))
	for _, o := range opts {
		h.Write([]byte("\x00" + o.Label + "\x00" + o.Key))
	}
	a.Rev = hex.EncodeToString(h.Sum(nil))[:16]
	return a
}
