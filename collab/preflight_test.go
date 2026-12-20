package collab_test

import (
	"testing"

	agents "github.com/dkropachev/universal-ai-sdk"
)

type hostOnlyBackend struct{ agents.Backend }

func (b hostOnlyBackend) Preflight(agents.Provider) (agents.CapabilitySnapshot, error) {
	return agents.CapabilitySnapshot{Features: []agents.Capability{{
		Feature: agents.FeatureCollaborationInvocation, Support: agents.SupportUnsupported,
		Availability: agents.AvailabilityUnknown, Evidence: "host-only backend",
	}}}, nil
}

func TestHostPatternsWithoutModelCollaborationInvocation(t *testing.T) {
	t.Parallel()
	for _, factory := range []conformanceFactory{
		conformanceRoomFactory(false, true), conformanceConnectionFactory(false, true),
		conformancePipelineFactory(false, true),
	} {
		t.Run(factory.Name, func(t *testing.T) {
			t.Parallel()
			f, turns := conformanceBoundaryStart(t, factory, "host-owned", func(s *conformanceSettings, o *agents.Options) {
				o.Backend = hostOnlyBackend{o.Backend}
				if factory.Pipeline {
					s.PipelineStagePolicy = true
					s.PipelinePolicy = conformancePipelineAcceptStage
				}
			})
			for _, team := range f.teams {
				s, err := team.Preflight("a")
				if err != nil || s.Lookup(agents.FeatureHostCollaboration).Support != agents.SupportSupported || s.Lookup(agents.FeatureCollaborationInvocation).Support != agents.SupportUnsupported {
					t.Fatal(s, err)
				}
			}
			if !factory.Pipeline {
				conformanceBoundaryComplete(t, f, "host-owned", turns, len(conformanceAliases(factory, "a")))
				return
			}
			// Each native return advances the exact work revision. Wait for its
			// accepted stage disposition before returning the next native turn.
			for _, alias := range conformanceAliases(factory, "a") {
				conformanceNative(t, f, turns[alias])
				conformancePipelineSealed(t, f, "host-owned", alias)
			}
			// This fully completed graph admits its own final policy report.
			// Settle it before the host proposes completion at another revision.
			conformanceObserve(t, f, func(agents.CollaborationSnapshot) bool {
				w := conformancePipelineState(f, "host-owned")
				for _, report := range w.Reports {
					if report.Host && report.Proposal.Key == "pipeline-final" {
						for _, result := range w.Results {
							if result.ReportID == report.ID && result.State != "pending" {
								if result.State != "unchanged" || result.Err != nil {
									t.Fatal("automatic final policy", result)
								}
								return true
							}
						}
					}
				}
				return false
			})
			conformanceAccept(t, f, "host-owned")
			conformanceTerminal(t, f, "host-owned", agents.WorkCompleted)
			f.input.Seal()
			conformanceWait(t, f.ctx, f.pattern.Done())
			conformanceLedger(t, f, len(conformanceAliases(factory, "a")))
		})
	}
}
