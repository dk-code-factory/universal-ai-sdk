package collab_test

import "testing"

// These entries are actual public factories only. All three delivered patterns join this runner through actual public factories.
func TestPatternConformance(t *testing.T) {
	t.Parallel()

	var factories []conformanceFactory
	for _, bounded := range []bool{false, true} {
		for _, prebound := range []bool{false, true} {
			factories = append(factories, conformanceRoomFactory(bounded, prebound), conformanceConnectionFactory(bounded, prebound), conformancePipelineFactory(bounded, prebound))
		}
	}
	conformanceRun(t, factories)
}
func conformanceRun(t *testing.T, factories []conformanceFactory) {
	for _, factory := range factories {
		t.Run(factory.Name, func(t *testing.T) {
			t.Parallel()

			if factory.Pipeline {
				conformancePipelineRun(t, factory)
				return
			}
			cases := []struct {
				name string
				run  func(*testing.T, conformanceFactory)
			}{
				{"S02_readiness", conformanceReadiness}, {"S03_identity_leases", conformanceIdentity},
				{"S04_host_authority", conformanceHostAuthority}, {"S05_delivery", conformanceDelivery},
				{"S06_concurrency_one", conformanceConcurrencyOne}, {"S07_stale_authority", conformanceStale},
				{"S08_ownership_end", conformanceOwnershipEnd}, {"S09_input_output", conformanceInputOutput},
				{"S10_finite_resources", conformanceResources}, {"S11_partial_accounting", conformancePartial},
				{"S12_terminal_races", conformanceRaces}, {"S13_visibility_stream", conformanceVisibility},
				{"S14_liveness", conformanceLiveness}, {"S15_work_ownership", conformanceOwnership},
				{"S16_replacement", conformanceReplacement},
				{"S07_boundaries_authority", conformanceBoundaryAuthority},
				{"S13_boundaries_visibility", conformanceBoundaryVisibility},
				{"S11_boundaries_supervisor", conformanceBoundarySupervisor},
				{"S10_boundaries_supervisor", conformanceBoundarySupervisorBounds},
				{"S10_boundaries_lifetime", conformanceBoundaryLifetime},
				{"S12_boundaries_terminal", conformanceBoundaryTerminal},
				{"S14_boundaries_liveness", conformanceBoundaryLiveness},
				{"S15_boundaries_validator", conformanceBoundaryOwnership},
				{"S11_boundaries_finance", conformanceBoundaryFinance},
				{"S11_boundaries_named_finance", conformanceBoundaryNamedFinance},
				{"S09_boundaries_ports", conformanceBoundaryPorts},
				{"S10_boundaries_history", conformanceBoundaryHistory},
				{"S13_boundaries_projections", conformanceBoundaryProjections},
			}
			for _, c := range cases {
				t.Run(c.name, func(t *testing.T) {
					t.Parallel()
					c.run(t, factory)
				})
			}
		})
	}
}
