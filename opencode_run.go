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

func (n *nativeAgent) runOpenCode(ctx context.Context, input []map[string]any, emit func(Event), scope *nativeTurnScope) (response Response, err error) {
	h := n.openCode
	output := newNativeOutput(emit)
	text := newOpenCodeText(output, n.config.StreamOutput)
	costs := map[string]*float64{n.conversation: nil}
	parents := map[string]bool{n.conversation: true}
	usage := map[string]*openCodeTokens{}
	var cost *float64
	descendants := h.hasChildren
	defer func() {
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
	// A barrier excludes updates from the preceding settled host message.
	if err = n.router.synchronize(ctx); err != nil {
		return response, err
	}
	for count := len(scope.events); count > 0; count-- {
		<-scope.events
	}
	// Child coverage is monotonic. Discover only whether a first child exists;
	// full recursive cost composition is needed only at settlement.
	if err = h.refreshChildCoverage(ctx); err != nil {
		return response, err
	}
	descendants = h.hasChildren
	prompt := openCodePrompt(input)
	promptID := prompt["id"].(string)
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
	accepted, delivered, started := false, false, false
	terminal := ""
	terminalError := ""
	finish := func() error {
		if !accepted || !delivered || !started || terminal == "" {
			return nil
		}
		// The execution terminal is observed on the one subscribed stream. The wait
		// route joins native finalization; an interrupt HTTP acknowledgement cannot.
		if e := h.request(ctx, "POST", "/api/experimental/session/"+url.PathEscape(n.conversation)+"/wait", nil, nil); e != nil {
			return e
		}
		if e := n.router.synchronize(ctx); e != nil {
			return e
		}
		snapshot, e := h.nativeCost(ctx)
		if e != nil {
			return e
		}
		cost = snapshot
		return nil
	}
	for {
		if accepted && delivered && started && terminal != "" {
			if err = finish(); err != nil {
				return response, err
			}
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
		case frame, ok := <-scope.events:
			if !ok {
				return response, n.conn.failure()
			}
			if !openCodeConsumedEvent(frame.Method) {
				continue
			}
			var e openCodeEventData
			if json.Unmarshal(frame.Params, &e) != nil {
				return response, typed(ErrProtocolFailure, "malformed OpenCode event")
			}
			if frame.Method == "form.created" {
				var data struct {
					Form openCodeForm `json:"form"`
				}
				if json.Unmarshal(frame.Params, &data) != nil {
					return response, typed(ErrProtocolFailure, "malformed OpenCode form")
				}
				if !parents[data.Form.SessionID] && !h.ownsSession(ctx, data.Form.SessionID) {
					continue
				}
				if data.Form.SessionID != n.conversation {
					descendants, h.hasChildren = true, true
					parents[data.Form.SessionID] = true
				}
				form := data.Form
				if err = callback(form.ID, func(parent context.Context) error { return n.answerOpenCodeForm(parent, form) }); err != nil {
					return response, err
				}
				continue
			}
			if e.SessionID != n.conversation {
				if frame.Method == "session.created" && parents[e.ParentID] {
					descendants = true
					parents[e.SessionID] = true
					costs[e.SessionID] = USD(0)
				}
				interaction := frame.Method == "permission.asked" || frame.Method == "permission.replied" || frame.Method == "form.replied" || frame.Method == "form.cancelled"
				if interaction && !parents[e.SessionID] && h.ownsSession(ctx, e.SessionID) {
					parents[e.SessionID] = true
					descendants, h.hasChildren = true, true
				}
				if !parents[e.SessionID] {
					continue
				}
				if frame.Method != "session.usage.updated" && !interaction {
					continue
				}
			}
			switch frame.Method {
			case "session.inbox.delivered":
				if e.InboxID == promptID {
					delivered = true
				}
			case "session.execution.started":
				started = true
			case "session.execution.succeeded", "session.execution.failed", "session.execution.interrupted":
				terminal = frame.Method
				terminalError = e.Error.Type
			case "session.text.delta", "session.text.ended":
				if err = text.consume(frame.Method, e); err != nil {
					return response, err
				}
			case "session.step.ended", "session.step.failed":
				if e.Tokens != nil && e.AssistantMessageID != "" {
					usage[e.AssistantMessageID] = e.Tokens
				}
			case "session.usage.updated":
				costs[e.SessionID] = nil
				if e.Cost != nil && finite(*e.Cost) && *e.Cost >= 0 {
					costs[e.SessionID] = e.Cost
				}
				value, known := 0.0, true
				for _, v := range costs {
					if v == nil {
						known = false
						break
					}
					value += *v
				}
				cost = nil
				if known && finite(value) && !descendants {
					cost = USD(value)
				}
			case "session.tool.input.started", "session.tool.called", "session.tool.progress", "session.tool.success", "session.tool.failed":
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
					allow, _ := n.tools.approval(parent, "permission.asked", "", details)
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
					return response, err
				}
			case "permission.replied":
				cancelInteraction(e.RequestID)
			case "form.replied", "form.cancelled":
				cancelInteraction(e.ID)
			}
		}
	}
}
