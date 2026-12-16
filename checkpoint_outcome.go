package agents

// Native/accounting owners retain spending. Outcome stores the genuine partial
// answer and only references the original accounting identities, including unknown
// cost; it never values the answer or adds a second ledger entry.
type checkpointOutcomeRecord struct {
	TaskID           string                 `json:"taskId"`
	AgentID          string                 `json:"agentId"`
	AccountingTaskID string                 `json:"accountingTaskId"`
	AccountingRunID  string                 `json:"accountingRunId"`
	Content          checkpointContentValue `json:"content"`
	Error            checkpointSafeError    `json:"error"`
}

func checkpointProjectOutcome(c checkpointContentConfiguration, o Outcome) (checkpointOutcomeRecord, error) {
	r := o.Result
	value, err := checkpointProjectText(c, "reports", r.Text, r.Structured, r.Text != "" || len(r.Structured) > 0, true)
	return checkpointOutcomeRecord{r.TaskID, r.AgentID, r.Cost.TaskID, r.Cost.RunID, value, checkpointClassifyError(o.Err)}, err
}
func checkpointValidateOutcome(v checkpointOutcomeRecord, c checkpointContentConfiguration) error {
	if !(checkpointRecordLabel(v.TaskID) && checkpointRecordLabel(v.AgentID) || v.TaskID == "" && v.AgentID == "") || !checkpointOptionalLabel(v.AccountingRunID) || !(v.AccountingTaskID == "" && v.AccountingRunID == "" || v.AccountingTaskID == v.TaskID && v.AccountingRunID != "") || v.Content.Category != "reports" || !v.Error.valid() {
		return checkpointFailure(errCheckpointInvalid, "outcome_identity", nil)
	}
	return checkpointValidateContent(c, v.Content)
}
func (o *checkpointNativeObserver) outcome(result Result, cause error) error {
	if o == nil {
		return nil
	}
	v, err := checkpointProjectOutcome(o.content, Outcome{Result: result, Err: cause})
	o.mu.Lock()
	defer o.mu.Unlock()
	if err != nil {
		o.err = err
		return err
	}
	o.outcomeRecord = &v
	return nil
}
