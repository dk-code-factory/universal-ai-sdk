package agents

import (
	"sort"
	"strings"
)

type openCodeTextBlock struct {
	message string
	ordinal int
}

// The native HTTP collector retains one growing builder per text block. Native
// ended events replace that block, while unrelated reasoning/tool frames never
// enter this collector. Ordinals determine final block order within a message.
type openCodeText struct {
	blocks    map[openCodeTextBlock]*strings.Builder
	order     []openCodeTextBlock
	messages  map[string]int
	output    *nativeOutput
	streaming bool
}

func newOpenCodeText(output *nativeOutput, streaming bool) *openCodeText {
	return &openCodeText{blocks: map[openCodeTextBlock]*strings.Builder{}, messages: map[string]int{}, output: output, streaming: streaming}
}
func (c *openCodeText) consume(kind string, e openCodeEventData) error {
	if !privateNativeKey(e.AssistantMessageID) || e.Ordinal < 0 {
		return typed(ErrProtocolFailure, "invalid OpenCode text identity")
	}
	key := openCodeTextBlock{e.AssistantMessageID, e.Ordinal}
	if _, ok := c.blocks[key]; !ok {
		if _, seen := c.messages[e.AssistantMessageID]; !seen {
			c.messages[e.AssistantMessageID] = len(c.messages)
		}
		c.order = append(c.order, key)
		c.blocks[key] = &strings.Builder{}
	}
	if kind == "session.text.delta" {
		c.blocks[key].WriteString(e.Delta)
		if c.streaming {
			c.output.output(EventOutputDelta, e.AssistantMessageID, e.Ordinal, e.Delta, "")
		}
	} else {
		c.blocks[key].Reset()
		c.blocks[key].WriteString(e.Text)
		if c.streaming {
			c.output.output(EventOutputMessage, e.AssistantMessageID, e.Ordinal, e.Text, "")
		}
	}
	return nil
}
func (c *openCodeText) value() string {
	sort.SliceStable(c.order, func(i, j int) bool {
		left, right := c.order[i], c.order[j]
		if left.message != right.message {
			return c.messages[left.message] < c.messages[right.message]
		}
		return left.ordinal < right.ordinal
	})
	var answer strings.Builder
	for _, key := range c.order {
		answer.WriteString(c.blocks[key].String())
	}
	return answer.String()
}
func (c *openCodeText) snapshots() {
	if !c.streaming {
		return
	}
	for _, key := range c.order {
		c.output.output(EventOutputMessage, key.message, key.ordinal, c.blocks[key].String(), "")
	}
}
