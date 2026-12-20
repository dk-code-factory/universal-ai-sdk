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
			conformanceBoundaryComplete(t, f, "host-owned", turns, len(conformanceAliases(factory, "a")))
		})
	}
}
