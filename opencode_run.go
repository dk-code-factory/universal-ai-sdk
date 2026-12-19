package agents

import (
	"context"
	"encoding/json"
	"net/url"
	"sync"
)

type openCodeTokens struct {
	Input, Output, Reasoning float64
	Cache                    struct{ Read, Write float64 }
}
type openCodeEventData struct {
	SessionID          string `json:"sessionID"`
	ParentID           string `json:"parentID"`
	AssistantMessageID string `json:"assistantMessageID"`
	InboxID            string `json:"inboxID"`
	ID                 string `json:"id"`
	RequestID          string `json:"requestID"`
	Ordinal            int    `json:"ordinal"`
	Delta, Text        string
	Cost               *float64
	Tokens             *openCodeTokens
	Error              struct{ Type string } `json:"error"`
}

func openCodeConsumedEvent(kind string) bool {
	switch kind {
	case "session.created", "session.inbox.delivered", "session.execution.started", "session.execution.succeeded", "session.execution.failed", "session.execution.interrupted", "session.text.delta", "session.text.ended", "session.step.ended", "session.step.failed", "session.usage.updated", "session.tool.input.started", "session.tool.called", "session.tool.progress", "session.tool.success", "session.tool.failed", "permission.asked", "permission.replied", "form.created", "form.replied", "form.cancelled":
		return true
	}
	return false
}

func openCodeInteractionEvent(kind string) bool {
	switch kind {
	case "permission.asked", "permission.replied", "form.created", "form.replied", "form.cancelled":
		return true
	}
	return false
}

func (n *nativeAgent) openCodeApproval(ctx context.Context, details json.RawMessage) (allow bool) {
	// The former protocol callback boundary contained user callback panics.
	// A failed native approval, including its event callback, must fail closed.
	defer func() {
		if recover() != nil {
			allow = false
		}
	}()
	allow, _ = n.tools.approval(ctx, "permission.asked", "", details)
	return allow
}

func (n *nativeAgent) runOpenCode(ctx context.Context, input []map[string]any, emit func(Event), scope *nativeTurnScope) (response Response, err error) {
	h := n.openCode
	output := newNativeOutput(emit)
	text := newOpenCodeText(output, n.config.StreamOutput)
	parents := map[string]bool{n.conversation: true}
	usage := map[string]*openCodeTokens{}
	var cost *float64
	fullSnapshot := false
	descendants := h.childrenKnown()
	defer func() {
		if !fullSnapshot && (descendants || h.childrenKnown()) {
			cost = nil
		}
		response.Text = text.value()
		values := map[string]float64{"inputTokens": 0, "outputTokens": 0, "thoughtTokens": 0, "cachedReadTokens": 0, "cachedWriteTokens": 0}
		for _, u := range usage {
			values["inputTokens"] += u.Input
			values["outputTokens"] += u.Output
			values["thoughtTokens"] += u.Reasoning
			values["cachedReadTokens"] += u.Cache.Read
			values["cachedWriteTokens"] += u.Cache.Write
		}
		if len(usage) > 0 {
			response.Usage, _ = json.Marshal(values)
		}
		response.Accounting = &NativeAccounting{Provider: OpenCode, Model: n.model, Usage: response.Usage, ReportedUSD: subtract(cost, n.openCodeCost)}
		n.openCodeCost = cost
	}()
	prompt := openCodePrompt(input)
	promptID := prompt["id"].(string)
	var callbacks sync.Mutex
	pending := map[string]context.CancelFunc{}
	defer func() {
		callbacks.Lock()
		for _, cancel := range pending {
			cancel()
		}
		callbacks.Unlock()
	}()
	callback := func(id string, run func(context.Context) error) error {
		callbacks.Lock()
		defer callbacks.Unlock()
		if id == "" || pending[id] != nil || len(pending) >= 256 {
			return typed(ErrProtocolFailure, "invalid OpenCode interaction identity")
		}
		parent, cancel := context.WithCancel(ctx)
		pending[id] = cancel
		go func() {
			defer cancel()
			if e := run(parent); e != nil && parent.Err() == nil {
				n.conn.fail(e)
			}
		}()
		return nil
	}
	cancelInteraction := func(id string) {
		callbacks.Lock()
		if cancel := pending[id]; cancel != nil {
			cancel()
			delete(pending, id)
		}
		callbacks.Unlock()
	}
	accepted, delivered := false, false
	liveExecution := false
	executionGeneration := 0
	terminal := ""
	terminalError := ""
	consume := func(frame wireFrame) error {
		if !openCodeConsumedEvent(frame.Method) {
			return nil
		}
		var e openCodeEventData
		if json.Unmarshal(frame.Params, &e) != nil {
			return typed(ErrProtocolFailure, "malformed OpenCode event")
		}
		if frame.Method == "form.created" {
			var data struct {
				Form openCodeForm `json:"form"`
			}
			if json.Unmarshal(frame.Params, &data) != nil {
				return typed(ErrProtocolFailure, "malformed OpenCode form")
			}
			if !parents[data.Form.SessionID] && !h.ownsSession(ctx, data.Form.SessionID) {
				return nil
			}
			if data.Form.SessionID != n.conversation {
				descendants = true
				h.noteChildren()
				if len(parents) < 1024 {
					parents[data.Form.SessionID] = true
				}
			}
			form := data.Form
			if err = callback(form.ID, func(parent context.Context) error { return n.answerOpenCodeForm(parent, form) }); err != nil {
				return err
			}
			return nil
		}
		if e.SessionID != n.conversation {
			if frame.Method == "session.created" && parents[e.ParentID] {
				descendants = true
				h.noteChildren()
				if len(parents) < 1024 {
					parents[e.SessionID] = true
				}
			}
			interaction := frame.Method == "permission.asked" || frame.Method == "permission.replied" || frame.Method == "form.replied" || frame.Method == "form.cancelled"
			if interaction && !parents[e.SessionID] && h.ownsSession(ctx, e.SessionID) {
				if len(parents) < 1024 {
					parents[e.SessionID] = true
				}
				descendants = true
				h.noteChildren()
			}
			if !parents[e.SessionID] {
				return nil
			}
			if frame.Method != "session.usage.updated" && !interaction {
				return nil
			}
		}
		switch frame.Method {
		case "session.inbox.delivered":
			if e.InboxID == promptID {
				// Delivery promotes this prompt within a native execution. A steer
				// can join an existing busy period whose start predates this Run.
				delivered = true
				liveExecution = true
			}
		case "session.execution.started":
			executionGeneration++
			liveExecution = true
		case "session.execution.succeeded", "session.execution.failed", "session.execution.interrupted":
			liveExecution = false
			if delivered && terminal == "" {
				terminal = frame.Method
				terminalError = e.Error.Type
			}
		case "session.text.delta", "session.text.ended":
			if !delivered {
				return nil
			}
			if err = text.consume(frame.Method, e); err != nil {
				return err
			}
		case "session.step.ended", "session.step.failed":
			if !delivered {
				return nil
			}
			if e.Tokens != nil && e.AssistantMessageID != "" {
				usage[e.AssistantMessageID] = e.Tokens
			}
		case "session.usage.updated":
			cost = nil
			if !descendants && !h.childrenKnown() && e.Cost != nil && finite(*e.Cost) && *e.Cost >= 0 {
				cost = e.Cost
			}
		case "session.tool.input.started", "session.tool.called", "session.tool.progress", "session.tool.success", "session.tool.failed":
			if !delivered {
				return nil
			}
			if n.config.StreamOutput && e.ID != "" {
				status := "running"
				switch frame.Method {
				case "session.tool.input.started":
					status = "started"
				case "session.tool.success":
					status = "completed"
				case "session.tool.failed":
					status = "failed"
				}
				output.progress(e.ID, "tool", status)
			}
		case "permission.asked":
			details := append(json.RawMessage(nil), frame.Params...)
			if err = callback(e.ID, func(parent context.Context) error {
				allow := n.openCodeApproval(parent, details)
				decision := "reject"
				if allow {
					decision = "once"
				}
				if parent.Err() != nil {
					n.rejectIdleOpenCodeInteraction(frame)
					return parent.Err()
				}
				return h.request(parent, "POST", "/api/session/"+url.PathEscape(e.SessionID)+"/permission/"+url.PathEscape(e.ID)+"/reply", map[string]string{"decision": decision}, nil)
			}); err != nil {
				return err
			}
		case "permission.replied":
			cancelInteraction(e.RequestID)
		case "form.replied", "form.cancelled":
			cancelInteraction(e.ID)
		}
		return nil
	}
	// Old output snapshots are stale; unresolved interactions are live obligations.
	if err = n.router.synchronize(ctx); err != nil {
		return response, err
	}
	for count := len(scope.events); count > 0; count-- {
		frame, ok := <-scope.events
		if !ok {
			return response, n.conn.failure()
		}
		if openCodeInteractionEvent(frame.Method) {
			if err = consume(frame); err != nil {
				return response, err
			}
		}
	}
	if err = h.refreshChildCoverage(ctx); err != nil {
		return response, err
	}
	descendants = descendants || h.childrenKnown()
	type receipt struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	submitted := make(chan error, 1)
	go func() {
		var queued receipt
		e := h.request(ctx, "POST", "/api/session/"+url.PathEscape(n.conversation)+"/prompt", prompt, &queued)
		if e == nil && queued.Data.ID != promptID {
			e = typed(ErrProtocolFailure, "invalid OpenCode prompt receipt")
		}
		if e == nil {
			e = n.router.bindTurn(scope, promptID)
		}
		submitted <- e
	}()
	type settlement struct {
		cost *float64
		err  error
	}
	var settled <-chan settlement
	settling := false
	settlementGeneration := 0
	settlementCtx, cancelSettlement := context.WithCancel(ctx)
	var settlementWorkers sync.WaitGroup
	defer func() { cancelSettlement(); settlementWorkers.Wait() }()
	for {
		if accepted && delivered && terminal != "" && !liveExecution && !settling {
			settling = true
			settlementGeneration = executionGeneration
			result := make(chan settlement, 1)
			settled = result
			settlementWorkers.Add(1)
			go func() {
				defer settlementWorkers.Done()
				// Joining native finalization may follow successors. Intake must
				// continue servicing their interactions until the join completes.
				e := h.request(settlementCtx, "POST", "/api/experimental/session/"+url.PathEscape(n.conversation)+"/wait", nil, nil)
				if e == nil {
					e = n.router.synchronize(settlementCtx)
				}
				var snapshot *float64
				if e == nil {
					snapshot, e = h.nativeCost(settlementCtx)
				}
				result <- settlement{snapshot, e}
			}()
		}
		select {
		case <-ctx.Done():
			return response, ctx.Err()
		case err = <-submitted:
			if err != nil {
				return response, err
			}
			accepted = true
			submitted = nil
		case result := <-settled:
			if result.err != nil {
				return response, result.err
			}
			// Preserve the finite prefix already routed before settlement ended.
			for count := len(scope.events); count > 0; count-- {
				frame, ok := <-scope.events
				if !ok {
					return response, n.conn.failure()
				}
				if err = consume(frame); err != nil {
					return response, err
				}
			}
			if liveExecution || executionGeneration != settlementGeneration {
				// Wait completion does not flush the independent SSE feed. A
				// known successor must end before return; then refresh settlement
				// and cost so an earlier snapshot cannot undercount that period.
				settled = nil
				settling = false
				continue
			}
			cost = result.cost
			fullSnapshot = true
			switch terminal {
			case "session.execution.interrupted":
				n.terminalInterrupt(scope, InterruptInterrupted)
				return response, errSettledInterrupt
			case "session.execution.failed":
				if terminalError == "provider.auth" {
					return response, typed(ErrAuthenticationRequired, "OpenCode provider authentication required")
				}
				return response, typed(ErrNativeFailure, "OpenCode execution failed")
			default:
				n.terminalInterrupt(scope, InterruptCompleted)
			}
			text.snapshots()
			return response, nil
		case frame, ok := <-scope.events:
			if !ok {
				return response, n.conn.failure()
			}
			if err = consume(frame); err != nil {
				return response, err
			}
		}
	}
}
