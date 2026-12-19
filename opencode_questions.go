package agents

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
	"time"
)

// Native background children can ask after the host turn has settled. With no
// active host request there is no callback authority: reject/cancel owned asks.
func (n *nativeAgent) rejectIdleOpenCodeInteraction(frame wireFrame) {
	h := n.openCode
	h.mu.Lock()
	if h.conn.ctx.Err() != nil {
		h.mu.Unlock()
		return
	}
	select {
	case h.idleInteractions <- struct{}{}:
		h.idleWorkers.Add(1)
		h.mu.Unlock()
	default:
		h.mu.Unlock()
		n.conn.fail(typed(ErrBackpressure, "OpenCode idle interaction capacity exceeded"))
		return
	}
	go func() {
		defer h.idleWorkers.Done()
		defer func() { <-h.idleInteractions }()
		ctx, cancel := context.WithTimeout(h.conn.ctx, 3*time.Second)
		defer cancel()
		var data struct {
			ID, SessionID string
			Form          openCodeForm
		}
		if json.Unmarshal(frame.Params, &data) != nil {
			n.conn.fail(typed(ErrProtocolFailure, "malformed OpenCode interaction"))
			return
		}
		id, session := data.ID, data.SessionID
		if frame.Method == "form.created" {
			id, session = data.Form.ID, data.Form.SessionID
		}
		if !h.ownsSession(ctx, session) {
			return
		}
		if !privateNativeKey(id) {
			n.conn.fail(typed(ErrProtocolFailure, "invalid OpenCode interaction identity"))
			return
		}
		path := "/api/session/" + url.PathEscape(session)
		var err error
		if frame.Method == "form.created" {
			err = h.request(ctx, "DELETE", path+"/form/"+url.PathEscape(id), nil, nil)
		} else {
			err = h.request(ctx, "POST", path+"/permission/"+url.PathEscape(id)+"/reply", map[string]string{"decision": "reject"}, nil)
		}
		if err != nil && h.conn.ctx.Err() == nil {
			n.conn.fail(err)
		}
	}()
}

type openCodeForm struct {
	ID        string `json:"id"`
	SessionID string `json:"sessionID"`
	Title     string `json:"title"`
	Fields    []struct {
		Key, Type, Title, Description string
		Required                      *bool
		Custom                        bool
		Options                       []struct{ Value, Label, Description string }
		// Constraints/defaults/conditional or hidden fields cannot be faithfully
		// represented by the shared Question API. Reject instead of weakening them.
		Hidden                                                                                     bool
		When, Default, MinLength, MaxLength, Pattern, Format, Minimum, Maximum, MinItems, MaxItems json.RawMessage
	} `json:"fields"`
}

func (n *nativeAgent) answerOpenCodeForm(ctx context.Context, form openCodeForm) error {
	path := "/api/session/" + url.PathEscape(form.SessionID) + "/form/" + url.PathEscape(form.ID)
	cancel := func() error {
		if ctx.Err() != nil {
			if n.conn.ctx.Err() != nil {
				return ctx.Err()
			}
			cleanupCtx, stop := context.WithTimeout(n.conn.ctx, 3*time.Second)
			defer stop()
			return n.openCode.request(cleanupCtx, "DELETE", path, nil, nil)
		}
		return n.openCode.request(ctx, "DELETE", path, nil, nil)
	}
	if !strings.HasPrefix(form.ID, "frm_") || !privateNativeKey(form.ID) {
		return typed(ErrProtocolFailure, "invalid OpenCode form identity")
	}
	request := QuestionRequest{Provider: OpenCode}
	values := map[string]map[string]string{}
	type shape struct{ multi, required bool }
	shapes := map[string]shape{}
	for _, f := range form.Fields {
		constrained := len(f.When)+len(f.Default)+len(f.MinLength)+len(f.MaxLength)+len(f.Pattern)+len(f.Format)+len(f.Minimum)+len(f.Maximum)+len(f.MinItems)+len(f.MaxItems) > 0
		if (f.Type != "string" && f.Type != "multiselect") || f.Hidden || constrained {
			return cancel()
		}
		if f.Type == "string" && f.Options != nil && len(f.Options) == 0 && !f.Custom {
			return cancel()
		}
		q := Question{ID: f.Key, Header: f.Title, Text: f.Description, MultiSelect: f.Type == "multiselect", AllowFreeText: f.Custom || (f.Type == "string" && f.Options == nil)}
		if q.Text == "" {
			q.Text = f.Title
		}
		if q.Text == "" {
			q.Text = form.Title
		}
		shapes[q.ID] = shape{multi: q.MultiSelect, required: f.Required != nil && *f.Required}
		values[q.ID] = map[string]string{}
		for _, o := range f.Options {
			id := newID()
			values[q.ID][id] = o.Value
			q.Options = append(q.Options, QuestionOption{ID: id, Label: o.Label, Description: o.Description})
		}
		request.Questions = append(request.Questions, q)
	}
	response, err := n.tools.question(ctx, request)
	if err != nil {
		return cancel()
	}
	answer := map[string]any{}
	for _, a := range response.Answers {
		s := shapes[a.QuestionID]
		if a.Text != nil {
			if s.required && !s.multi && *a.Text == "" {
				return cancel()
			}
			if s.multi {
				// Shared Text is one custom value, not a delimiter-encoded list.
				answer[a.QuestionID] = []string{*a.Text}
			} else {
				answer[a.QuestionID] = *a.Text
			}
			continue
		}
		selected := []string{}
		for _, id := range a.OptionIDs {
			selected = append(selected, values[a.QuestionID][id])
		}
		if s.multi {
			answer[a.QuestionID] = selected
		} else {
			if s.required && selected[0] == "" {
				return cancel()
			}
			answer[a.QuestionID] = selected[0]
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return n.openCode.request(ctx, "POST", path+"/reply", map[string]any{"answer": answer}, nil)
}
