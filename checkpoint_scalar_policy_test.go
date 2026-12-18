package agents

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestCheckpointScalarPolicyDescriptorsSurviveContentOffWithoutAuthority(t *testing.T) {
	t.Parallel()
	c := checkpointOwnerConfiguration{Version: 1, OwnershipRevision: 3, ParticipantPolicyRevision: 4,
		Capacities: []checkpointOwnerCapacity{{"coordinator.repairs", 0}, {"work.pending", 32}},
		Timeouts:   []checkpointOwnerTimeout{{"work", int64(time.Second)}},
		Requirements: []checkpointSemanticRequirement{
			{Kind: "grant_validator", Identity: "unknown", NeedsRebind: true},
			{Kind: "status_policy", Identity: "known", HostID: "host.status", Version: "2", NeedsRebind: true},
		}}
	if !checkpointValidateConfiguration(c) {
		t.Fatal(c)
	}
	off := scalarConfiguration(t, checkpointContentConfiguration{})
	content, err := checkpointProjectText(off, "reports", "REPORT_SECRET", nil, true, true)
	scalarContentValid(t, off, content, err)
	encoded := scalarJSON(t, struct {
		Configuration checkpointOwnerConfiguration `json:"configuration"`
		Content       checkpointContentValue       `json:"content"`
	}{c, content})
	for _, expected := range []string{`"identity":"unknown"`, `"hostId":"host.status"`, `"version":"2"`, `"needsRebind":true`, `"ownershipRevision":3`} {
		if !bytes.Contains(encoded, []byte(expected)) {
			t.Fatal("lost semantic evidence", expected)
		}
	}
	if bytes.Contains(encoded, []byte("REPORT_SECRET")) {
		t.Fatal("content persisted")
	}
	// These descriptors contain no callback, permit, native configuration or
	// executable binding; even a known host policy still requires explicit rebind.
	c.Requirements[1].NeedsRebind = false
	if checkpointValidateConfiguration(c) {
		t.Fatal("descriptor conferred restored authority")
	}
}

func TestCheckpointScalarPolicyConfigurationIsClosedAndBounded(t *testing.T) {
	t.Parallel()
	for _, c := range []checkpointOwnerConfiguration{
		{}, {Version: 2}, {Version: 1, Capacities: make([]checkpointOwnerCapacity, 129)},
		{Version: 1, Timeouts: make([]checkpointOwnerTimeout, 33)}, {Version: 1, Requirements: make([]checkpointSemanticRequirement, 17)},
		{Version: 1, Capacities: []checkpointOwnerCapacity{{"private.native_token", 1}}},
		{Version: 1, Capacities: []checkpointOwnerCapacity{{"participants", 1}, {"participants", 2}}},
		{Version: 1, Capacities: []checkpointOwnerCapacity{{"work.pending", 1}, {"participants", 2}}},
		{Version: 1, Timeouts: []checkpointOwnerTimeout{{"private", 1}}},
		{Version: 1, Timeouts: []checkpointOwnerTimeout{{"work", -1}}},
		{Version: 1, Timeouts: []checkpointOwnerTimeout{{"work", 1}, {"work", 2}}},
		{Version: 1, Requirements: []checkpointSemanticRequirement{{Kind: "private_callback", Identity: "unknown", NeedsRebind: true}}},
		{Version: 1, Requirements: []checkpointSemanticRequirement{{Kind: "status_policy", Identity: "unknown", HostID: "invented", NeedsRebind: true}}},
		{Version: 1, Requirements: []checkpointSemanticRequirement{{Kind: "status_policy", Identity: "unknown", Version: "invented", NeedsRebind: true}}},
		{Version: 1, Requirements: []checkpointSemanticRequirement{{Kind: "status_policy", Identity: "known", HostID: "host", NeedsRebind: true}}},
		{Version: 1, Requirements: []checkpointSemanticRequirement{{Kind: "status_policy", Identity: "known", HostID: strings.Repeat("x", 257), Version: "1", NeedsRebind: true}}},
		{Version: 1, Requirements: []checkpointSemanticRequirement{{Kind: "status_policy", Identity: "invented", NeedsRebind: true}}},
	} {
		if checkpointValidateConfiguration(c) {
			t.Fatal("invalid descriptor accepted", c)
		}
	}
	for _, value := range []uint64{0, 1, ^uint64(0)} {
		if !checkpointValidateConfiguration(checkpointOwnerConfiguration{Version: 1, Capacities: []checkpointOwnerCapacity{{"work.pending", value}}}) {
			t.Fatal("finite capacity rejected", value)
		}
	}
	for _, duration := range []int64{0, int64(time.Second), 1<<63 - 1} {
		if !checkpointValidateConfiguration(checkpointOwnerConfiguration{Version: 1, Timeouts: []checkpointOwnerTimeout{{"work", duration}}}) {
			t.Fatal("finite timeout rejected", duration)
		}
	}
}

func TestCheckpointScalarPolicyRequirementsNormalizeIndependentCopies(t *testing.T) {
	t.Parallel()
	input := []CheckpointPolicyRequirement{{Kind: "status_policy", HostID: "host.status", Version: "2"}, {Kind: "grant_validator", HostID: "host.grants", Version: "1"}}
	out, err := checkpointNormalizeRequirements(input)
	if err != nil || len(out) != 2 || out[0].Kind != "grant_validator" || input[0].Kind != "status_policy" {
		t.Fatal(out, err)
	}
	input[0].HostID = "mutated caller"
	if out[1].HostID != "host.status" {
		t.Fatal("caller mutation changed normalized requirements")
	}
	out[0].Version = "mutated result"
	if input[1].Version != "1" {
		t.Fatal("normalizer returned caller storage")
	}
	for _, invalid := range [][]CheckpointPolicyRequirement{
		{{Kind: "private_callback", HostID: "host", Version: "1"}}, {{Kind: "status_policy", HostID: "host"}},
		{{Kind: "status_policy", HostID: " ", Version: "1"}}, {{Kind: "status_policy", HostID: "host", Version: string([]byte{0xff})}},
		{{Kind: "status_policy", HostID: "host", Version: "1"}, {Kind: "status_policy", HostID: "other", Version: "2"}},
	} {
		if _, err := checkpointNormalizeRequirements(invalid); !errors.Is(err, errCheckpointInvalid) {
			t.Fatal(err)
		}
	}
	if _, err := checkpointNormalizeRequirements(make([]CheckpointPolicyRequirement, 17)); !errors.Is(err, errCheckpointLimit) {
		t.Fatal(err)
	}
	if out, err := checkpointNormalizeRequirements(nil); err != nil || out != nil {
		t.Fatal(out, err)
	}
}
