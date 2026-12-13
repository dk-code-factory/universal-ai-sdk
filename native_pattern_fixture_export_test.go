package agents

import "testing"

// PatternNativeFixtureForTest exposes only the existing pinned offline transport
// fixture to this package's external public-pattern tests. It is absent from the
// production package and leaves the installed fixture/wire behavior unchanged.
func PatternNativeFixtureForTest(t *testing.T, provider Provider, extra ...string) *SDKRuntime {
	t.Helper()
	return fixtureRuntime(t, provider, extra...)
}
