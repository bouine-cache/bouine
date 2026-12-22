package config

import (
	"reflect"
	"regexp"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// secretSentinel is planted in every secret field before Redacted runs.
const secretSentinel = "must-not-survive-redaction"

// secretFieldName marks the field names that hold credentials.
var secretFieldName = regexp.MustCompile(`(?i)token|secret|password|passphrase|apikey|keyfile|certfile`)

// walkSecretFields calls visit with its path for every exported field of v whose name marks it
// as a secret. Structs, pointers to structs and slices of structs are materialised on the
// way, so a secret declared in a new nested type is reached without touching these tests.
func walkSecretFields(v reflect.Value, path string, visit func(path string, field reflect.Value)) {
	t := v.Type()
	for i := range t.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		fieldValue := v.Field(i)
		fieldPath := path + field.Name
		switch fieldValue.Kind() {
		case reflect.Struct:
			walkSecretFields(fieldValue, fieldPath+".", visit)
			continue
		case reflect.Pointer:
			if fieldValue.Type().Elem().Kind() != reflect.Struct {
				continue
			}
			if fieldValue.IsNil() {
				fieldValue.Set(reflect.New(fieldValue.Type().Elem()))
			}
			walkSecretFields(fieldValue.Elem(), fieldPath+".", visit)
			continue
		case reflect.Slice:
			elem := fieldValue.Type().Elem()
			if elem.Kind() == reflect.Pointer {
				elem = elem.Elem()
			}
			if elem.Kind() != reflect.Struct {
				break
			}
			if fieldValue.Len() == 0 {
				fieldValue.Set(reflect.MakeSlice(fieldValue.Type(), 1, 1))
			}
			element := fieldValue.Index(0)
			if element.Kind() == reflect.Pointer {
				if element.IsNil() {
					element.Set(reflect.New(elem))
				}
				element = element.Elem()
			}
			walkSecretFields(element, fieldPath+".", visit)
			continue
		}
		if secretFieldName.MatchString(field.Name) {
			visit(fieldPath, fieldValue)
		}
	}
}

func secretPaths(v reflect.Value) []string {
	var paths []string
	walkSecretFields(v, "", func(path string, _ reflect.Value) {
		paths = append(paths, path)
	})
	return paths
}

func plantSecrets(v reflect.Value) {
	walkSecretFields(v, "", func(_ string, field reflect.Value) {
		switch field.Kind() {
		case reflect.String:
			field.SetString(secretSentinel)
		case reflect.Slice:
			field.Set(reflect.ValueOf([]string{secretSentinel}))
		default:
			panic("secret field of an unsupported kind: " + field.Kind().String())
		}
	})
}

func TestRedacted_FindsTheKnownSecrets(t *testing.T) {
	t.Parallel()

	paths := secretPaths(reflect.ValueOf(&Config{}).Elem())

	for _, want := range []string{
		"Admin.Token",
		"Cloudflare.APIToken",
		"Cloudflare.APITokens",
		"Fastly.APIToken",
		"TLS.Certs.CertFile",
		"TLS.Certs.KeyFile",
		"Cluster.TLS.CertFile",
		"Cluster.TLS.KeyFile",
	} {
		assert.True(t, slices.Contains(paths, want), "secret field not reached: %s", want)
	}
}

func TestRedacted_EmptiesEverySecretField(t *testing.T) {
	t.Parallel()
	cfg := &Config{}
	plantSecrets(reflect.ValueOf(cfg).Elem())

	redacted := reflect.New(reflect.TypeFor[Config]())
	redacted.Elem().Set(reflect.ValueOf(cfg.Redacted()))

	walkSecretFields(redacted.Elem(), "", func(path string, field reflect.Value) {
		assert.True(t, field.IsZero(), "secret survived redaction: %s", path)
	})
}

func TestRedacted_LeavesTheOriginalUntouched(t *testing.T) {
	t.Parallel()
	cfg := &Config{}
	plantSecrets(reflect.ValueOf(cfg).Elem())

	_ = cfg.Redacted()

	walkSecretFields(reflect.ValueOf(cfg).Elem(), "", func(path string, field reflect.Value) {
		assert.False(t, field.IsZero(), "redaction mutated the running configuration: %s", path)
	})
}

func TestRedacted_PreservesNonSecrets(t *testing.T) {
	t.Parallel()
	cfg := Config{
		Admin:      AdminConfig{MaxBatchSize: 10, Token: "admin-secret"},
		Cloudflare: CloudflareConfig{ZoneID: "zone123", APIToken: "cf-secret", APITokens: []string{"cf-extra"}},
		TLS:        TLS{Certs: []TLSCert{{CertFile: "/cert.pem", KeyFile: "/key.pem"}}},
		Cluster:    Cluster{TLS: ClusterTLS{CertFile: "/cluster.pem", KeyFile: "/cluster.key"}},
		Fastly:     FastlyConfig{ServiceID: "svc-1", APIToken: "fastly-secret"},
	}

	out := cfg.Redacted()

	assert.Equal(t, 10, out.Admin.MaxBatchSize)
	assert.Equal(t, "zone123", out.Cloudflare.ZoneID)
	assert.Equal(t, "", out.Admin.Token)
	assert.Equal(t, "", out.Cloudflare.APIToken)
	assert.Empty(t, out.Cloudflare.APITokens)
	assert.Empty(t, out.TLS.Certs)
	assert.Equal(t, "", out.Cluster.TLS.CertFile)
	assert.Equal(t, "svc-1", out.Fastly.ServiceID)
	assert.Equal(t, "", out.Fastly.APIToken)
	require.Len(t, cfg.Cloudflare.APITokens, 1, "the original list must keep its token")
}
