package controlplane

import (
	"testing"

	"github.com/nspcc-dev/neofs-sdk-go/container"
	"github.com/stretchr/testify/require"
)

func TestCORSAttributes(t *testing.T) {
	var c container.Container
	// The gateway marshals omitted XML header lists as null.
	for _, value := range []string{
		`[{"AllowedMethods":["GET"],"AllowedOrigins":["*"],"AllowedHeaders":null,"ExposeHeaders":null}]`,
		`[{"AllowedMethods":["GET"],"AllowedOrigins":["*"]}]`,
		`[{"AllowedMethods":["PUT"],"AllowedOrigins":["*"],"AllowedHeaders":["x-amz-*"],"ExposeHeaders":["ETag"]}]`,
	} {
		require.NoError(t, validateAttribute(c, "CORS", value), value)
	}
	for _, value := range []string{
		`[{"AllowedOrigins":["*"]}]`,
		`[{"AllowedMethods":["GET"]}]`,
		`[{"AllowedMethods":["GET"],"AllowedOrigins":["*"],"AllowedHeaders":["**"]}]`,
		`[{"AllowedMethods":["GET"],"AllowedOrigins":["*"],"ExposeHeaders":["*"]}]`,
	} {
		require.Error(t, validateAttribute(c, "CORS", value), value)
	}
}
