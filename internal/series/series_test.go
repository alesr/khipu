package series

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type computeIDInput struct {
	resourceAttrs map[string]string
	scopeName     string
	scopeVersion  string
	metricName    string
	attrs         map[string]string
}

func TestComputeID_StableScenarios(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		left      computeIDInput
		right     computeIDInput
		wantEqual bool
	}{
		{
			name: "deterministic for identical input",
			left: computeIDInput{
				resourceAttrs: map[string]string{"host.name": "web-01", "service.name": "api"},
				scopeName:     "scope",
				scopeVersion:  "1.0",
				metricName:    "http.requests",
				attrs:         map[string]string{"method": "GET", "status": "200"},
			},
			right: computeIDInput{
				resourceAttrs: map[string]string{"host.name": "web-01", "service.name": "api"},
				scopeName:     "scope",
				scopeVersion:  "1.0",
				metricName:    "http.requests",
				attrs:         map[string]string{"method": "GET", "status": "200"},
			},
			wantEqual: true,
		},
		{
			name: "map key order does not affect ID",
			left: computeIDInput{
				resourceAttrs: map[string]string{"z": "1", "a": "2", "m": "3"},
				scopeName:     "s",
				scopeVersion:  "v",
				metricName:    "m",
			},
			right: computeIDInput{
				resourceAttrs: map[string]string{"a": "2", "m": "3", "z": "1"},
				scopeName:     "s",
				scopeVersion:  "v",
				metricName:    "m",
			},
			wantEqual: true,
		},
		{
			name: "nil and empty maps are equivalent",
			left: computeIDInput{
				scopeName:    "s",
				scopeVersion: "v",
				metricName:   "m",
			},
			right: computeIDInput{
				resourceAttrs: map[string]string{},
				scopeName:     "s",
				scopeVersion:  "v",
				metricName:    "m",
				attrs:         map[string]string{},
			},
			wantEqual: true,
		},
		{
			name: "key containing = is distinct from value containing =",
			left: computeIDInput{
				resourceAttrs: map[string]string{"a=b": "c"},
				scopeName:     "s",
				scopeVersion:  "v",
				metricName:    "m",
			},
			right: computeIDInput{
				resourceAttrs: map[string]string{"a": "b=c"},
				scopeName:     "s",
				scopeVersion:  "v",
				metricName:    "m",
			},
			wantEqual: false,
		},
		{
			name: "NUL in value is distinct from NUL spanning key boundary",
			left: computeIDInput{
				resourceAttrs: map[string]string{"a": "b\x00c", "d": "e"},
				scopeName:     "s",
				scopeVersion:  "v",
				metricName:    "m",
			},
			right: computeIDInput{
				resourceAttrs: map[string]string{"a": "b", "c\x00d": "e"},
				scopeName:     "s",
				scopeVersion:  "v",
				metricName:    "m",
			},
			wantEqual: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			leftID := idFromInput(tt.left)
			rightID := idFromInput(tt.right)

			if tt.wantEqual {
				assert.Equal(t, leftID, rightID)
				return
			}
			assert.NotEqual(t, leftID, rightID)
		})
	}
}

func TestComputeID_DifferentIdentityFields(t *testing.T) {
	t.Parallel()

	base := computeIDInput{
		resourceAttrs: map[string]string{"host.name": "web-01"},
		scopeName:     "scope",
		scopeVersion:  "1.0",
		metricName:    "metric",
		attrs:         map[string]string{"method": "GET"},
	}
	baseID := idFromInput(base)

	tests := []struct {
		name string
		in   computeIDInput
	}{
		{
			name: "different resource attribute",
			in: computeIDInput{
				resourceAttrs: map[string]string{"host.name": "web-02"},
				scopeName:     "scope",
				scopeVersion:  "1.0",
				metricName:    "metric",
				attrs:         map[string]string{"method": "GET"},
			},
		},
		{
			name: "different scope name",
			in: computeIDInput{
				resourceAttrs: map[string]string{"host.name": "web-01"},
				scopeName:     "other-scope",
				scopeVersion:  "1.0",
				metricName:    "metric",
				attrs:         map[string]string{"method": "GET"},
			},
		},
		{
			name: "different scope version",
			in: computeIDInput{
				resourceAttrs: map[string]string{"host.name": "web-01"},
				scopeName:     "scope",
				scopeVersion:  "2.0",
				metricName:    "metric",
				attrs:         map[string]string{"method": "GET"},
			},
		},
		{
			name: "different metric name",
			in: computeIDInput{
				resourceAttrs: map[string]string{"host.name": "web-01"},
				scopeName:     "scope",
				scopeVersion:  "1.0",
				metricName:    "other.metric",
				attrs:         map[string]string{"method": "GET"},
			},
		},
		{
			name: "different data point attributes",
			in: computeIDInput{
				resourceAttrs: map[string]string{"host.name": "web-01"},
				scopeName:     "scope",
				scopeVersion:  "1.0",
				metricName:    "metric",
				attrs:         map[string]string{"method": "POST"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.NotEqual(t, baseID, idFromInput(tt.in))
		})
	}
}

func TestComputeID_HandlesEmptyInputs(t *testing.T) {
	t.Parallel()

	require.NotPanics(t, func() {
		ComputeID(nil, "", "", "", nil)
	})
}

func idFromInput(in computeIDInput) ID {
	return ComputeID(in.resourceAttrs, in.scopeName, in.scopeVersion, in.metricName, in.attrs)
}
