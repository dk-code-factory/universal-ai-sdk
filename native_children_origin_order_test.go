package agents

import (
	"encoding/json"
	"testing"
)

func TestNativeCodexNestedSpawnBeforeBindingRetainsLaunch(t *testing.T) {
	t.Parallel()

	correlation := Correlation{CollaborationID: "original-collaboration", WorkID: "original-work", Participant: "original-member"}
	for _, bindFirst := range []bool{false, true} {
		name := "spawn-before-binding"
		if bindFirst {
			name = "binding-before-spawn"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			r := parserRouter(Codex)
			s, err := r.begin(Request{TaskID: "original-task", Correlation: correlation})
			if err != nil {
				t.Fatal(err)
			}
			bind := func() {
				t.Helper()
				if err := r.bindTurn(s, "private-root-turn"); err != nil {
					t.Fatal(err)
				}
			}
			if bindFirst {
				bind()
			}
			for _, edge := range [][2]string{{"private-root", "A"}, {"A", "B"}, {"B", "C"}} {
				turn := "private-root-turn"
				if edge[0] != "private-root" {
					turn = "private-child-turn"
				}
				body, _ := json.Marshal(map[string]any{"threadId": edge[0], "turnId": turn, "item": map[string]any{"type": "collabAgentToolCall", "tool": "spawnAgent", "senderThreadId": edge[0], "receiverThreadIds": []string{edge[1]}}})
				parseChild(t, r, "item/completed", string(body))
			}
			if !bindFirst {
				for _, child := range r.snapshot().Children {
					if child.OriginKnown {
						t.Fatal("unbound response fabricated launch correlation", child)
					}
				}
				bind()
			}
			for _, key := range []string{"A", "B", "C"} {
				child := r.children[key].value
				if !child.OriginKnown || child.TaskID != "original-task" || child.Correlation != correlation || !child.AncestryKnown {
					t.Fatalf("nested spawn lost deferred original launch: %s %+v", key, child)
				}
			}
			r.end(s)
			later, err := r.begin(Request{TaskID: "later-task", Correlation: Correlation{CollaborationID: "later", WorkID: "later", Participant: "later"}})
			if err != nil {
				t.Fatal(err)
			}
			defer r.end(later)
			if err := r.bindTurn(later, "private-later-turn"); err != nil {
				t.Fatal(err)
			}
			parseChild(t, r, "turn/started", `{"threadId":"B","turn":{"id":"later-child-run","status":"inProgress"}}`)
			parseChild(t, r, "thread/started", `{"thread":{"id":"ancestry-only","parentThreadId":"B"}}`)
			if child := r.children["ancestry-only"].value; child.OriginKnown || child.TaskID != "" || !child.AncestryKnown {
				t.Fatal("ancestry-only child inherited work authority", child)
			}
			parseChild(t, r, "thread/started", `{"thread":{"id":"B","parentThreadId":"A","sessionId":"private-B-session"}}`)
			tool := r.toolContext(json.RawMessage(`{"threadId":"B","sessionId":"private-B-session"}`))
			if tool.Origin != NativeToolChild || tool.ChildID != r.children["B"].value.ChildID || tool.OriginKnown || tool.TaskID != "" || tool.Correlation != (Correlation{}) || tool.RunID != "" {
				t.Fatal("original launch proof authorized a later HTTP run", tool)
			}
			if child := r.children["B"].value; child.TaskID != "original-task" || child.Correlation != correlation {
				t.Fatal("later parent rebound original launch", child)
			}
		})
	}
}
