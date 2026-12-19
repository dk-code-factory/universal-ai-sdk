package agents

import (
	"context"
	"encoding/json"
	"net/url"
	"strings"
)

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
	path := "/api/session/" + url.PathEscape(n.conversation) + "/form/" + url.PathEscape(form.ID)
	cancel := func() error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return n.openCode.request(ctx, "DELETE", path, nil, nil)
	}
	if !strings.HasPrefix(form.ID, "frm_") || !privateNativeKey(form.ID) {
		return typed(ErrProtocolFailure, "invalid OpenCode form identity")
	}
	request := QuestionRequest{Provider: OpenCode}
	values := map[string]map[string]string{}
	for _, f := range form.Fields {
		constrained := len(f.When)+len(f.Default)+len(f.MinLength)+len(f.MaxLength)+len(f.Pattern)+len(f.Format)+len(f.Minimum)+len(f.Maximum)+len(f.MinItems)+len(f.MaxItems) > 0
		if (f.Type != "string" && f.Type != "multiselect") || f.Hidden || constrained || (f.Required == nil || !*f.Required) {
			return cancel()
		}
		q := Question{ID: f.Key, Header: f.Title, Text: f.Description, MultiSelect: f.Type == "multiselect", AllowFreeText: f.Type == "string" && (len(f.Options) == 0 || f.Custom)}
		if q.Text == "" {
			q.Text = f.Title
		}
		if q.Text == "" {
			q.Text = form.Title
		}
		if q.MultiSelect && f.Custom {
			return cancel()
		}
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
		if a.Text != nil {
			if *a.Text == "" {
				return cancel()
			}
			answer[a.QuestionID] = *a.Text
			continue
		}
		selected := []string{}
		for _, id := range a.OptionIDs {
			selected = append(selected, values[a.QuestionID][id])
		}
		multi := false
		for _, q := range request.Questions {
			if q.ID == a.QuestionID {
				multi = q.MultiSelect
			}
		}
		if multi {
			answer[a.QuestionID] = selected
		} else {
			answer[a.QuestionID] = selected[0]
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return n.openCode.request(ctx, "POST", path+"/reply", map[string]any{"answer": answer}, nil)
}
