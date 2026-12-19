package graphql

import "testing"

func TestStatusSchemaExposesGenerationFreshness(t *testing.T) {
	for _, name := range []string{"hereGenerationStale", "hereLastBeat"} {
		if serviceStatus.Fields()[name] == nil {
			t.Errorf("ServiceStatus omits %s", name)
		}
	}
}
