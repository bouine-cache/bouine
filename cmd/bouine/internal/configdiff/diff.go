// Package configdiff compares two effective configs leaf-by-leaf and
// reports YAML-keyed paths, so diff output matches both the config
// file vocabulary and the hot-knob keys. Shared by the config diff
// subcommand and the daemon's reload coverage report.
package configdiff

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/bouine-cache/bouine/internal/config"
)

// Row is one differing leaf between two effective configs.
type Row struct {
	Path string `json:"path"`
	A    string `json:"a"`
	B    string `json:"b"`
}

var durationType = reflect.TypeOf(time.Duration(0))

// Configs walks two configs in lockstep and returns every
// differing leaf, sorted by path. Paths use YAML field names so they
// match the config file and the hot-knob keys (cluster.ban_ttl).
func Configs(a, b *config.Config) []Row {
	var rows []Row
	diffConfigValue(reflect.ValueOf(a), reflect.ValueOf(b), "", &rows)
	sort.Slice(rows, func(i, j int) bool { return rows[i].Path < rows[j].Path })
	return rows
}

// diffConfigValue records differences between two values of the same
// type into rows. Pointer pairs are dereferenced; nil-vs-set is a
// leaf difference.
func diffConfigValue(a, b reflect.Value, path string, rows *[]Row) {
	if a.Kind() == reflect.Pointer {
		if a.IsNil() != b.IsNil() {
			*rows = append(*rows, Row{path, formatConfigValue(a), formatConfigValue(b)})
			return
		}
		if a.IsNil() {
			return
		}
		diffConfigValue(a.Elem(), b.Elem(), path, rows)
		return
	}
	switch a.Kind() {
	case reflect.Struct:
		diffConfigStruct(a, b, path, rows)
	case reflect.Slice, reflect.Array:
		diffConfigSlice(a, b, path, rows)
	case reflect.Map:
		diffConfigMap(a, b, path, rows)
	default:
		diffConfigLeaf(a, b, path, rows)
	}
}

func diffConfigStruct(a, b reflect.Value, path string, rows *[]Row) {
	for i := range a.NumField() {
		field := a.Type().Field(i)
		if !field.IsExported() {
			continue
		}
		name := configFieldName(field)
		if name == "" {
			continue
		}
		diffConfigValue(a.Field(i), b.Field(i), joinConfigPath(path, name), rows)
	}
}

// diffConfigSlice compares element-wise by index; an index present on
// only one side is reported against "<absent>".
func diffConfigSlice(a, b reflect.Value, path string, rows *[]Row) {
	for i := range max(a.Len(), b.Len()) {
		child := fmt.Sprintf("%s[%d]", path, i)
		switch {
		case i >= a.Len():
			*rows = append(*rows, Row{child, "<absent>", formatConfigValue(b.Index(i))})
		case i >= b.Len():
			*rows = append(*rows, Row{child, formatConfigValue(a.Index(i)), "<absent>"})
		default:
			diffConfigValue(a.Index(i), b.Index(i), child, rows)
		}
	}
}

// diffConfigMap compares the union of both key sets, sorted for
// deterministic output; config maps are string-keyed.
func diffConfigMap(a, b reflect.Value, path string, rows *[]Row) {
	keys := make([]string, 0, a.Len()+b.Len())
	seen := make(map[string]struct{}, a.Len()+b.Len())
	for _, k := range append(a.MapKeys(), b.MapKeys()...) {
		key := fmt.Sprintf("%v", k.Interface())
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		child := joinConfigPath(path, key)
		av := a.MapIndex(reflect.ValueOf(key).Convert(a.Type().Key()))
		bv := b.MapIndex(reflect.ValueOf(key).Convert(b.Type().Key()))
		switch {
		case av.IsValid() && bv.IsValid():
			diffConfigValue(av, bv, child, rows)
		case av.IsValid():
			*rows = append(*rows, Row{child, formatConfigValue(av), "<absent>"})
		default:
			*rows = append(*rows, Row{child, "<absent>", formatConfigValue(bv)})
		}
	}
}

func diffConfigLeaf(a, b reflect.Value, path string, rows *[]Row) {
	if a.Type() == durationType {
		if a.Int() != b.Int() {
			*rows = append(*rows, Row{
				path, time.Duration(a.Int()).String(), time.Duration(b.Int()).String(),
			})
		}
		return
	}
	if !a.Equal(b) {
		*rows = append(*rows, Row{path, formatConfigValue(a), formatConfigValue(b)})
	}
}

// formatConfigValue renders one side of a difference; durations are
// humanized (24h0m0s, not nanoseconds) so the output is readable.
func formatConfigValue(v reflect.Value) string {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return "<unset>"
		}
		return formatConfigValue(v.Elem())
	}
	if v.Type() == durationType {
		return time.Duration(v.Int()).String()
	}
	return fmt.Sprintf("%v", v.Interface())
}

// configFieldName maps a struct field to its YAML key so diff paths
// match the config file vocabulary. Returns "" for fields excluded
// from serialization ("-").
func configFieldName(field reflect.StructField) string {
	for _, tag := range []string{"yaml", "json"} {
		if name, _, _ := strings.Cut(field.Tag.Get(tag), ","); name != "" {
			return name
		}
	}
	return strings.ToLower(field.Name)
}

func joinConfigPath(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}
