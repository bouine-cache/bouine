package cli

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/bouine-cache/bouine/internal/config"
)

type diffInner struct {
	Plain string
}

// diffLeaf carries one field per naming rule and one field per kind the diff walks.
type diffLeaf struct {
	Excluded string `yaml:"-"`
	hidden   bool
	Plain    string
	Tagged   string         `yaml:"tagged"`
	JSONKey  int            `json:"json_key"`
	Dur      time.Duration  `yaml:"dur"`
	Ptr      *int           `yaml:"ptr,omitempty"`
	Inner    *diffInner     `yaml:"inner,omitempty"`
	Items    []string       `yaml:"items,omitempty"`
	Pair     [2]int         `yaml:"pair,omitempty"`
	Labels   map[string]int `yaml:"labels,omitempty"`
	PlainDur time.Duration
}

type diffTop struct {
	P     *int
	Value diffInner
}

// diffPair walks two same-typed values and returns the rows, in output order.
func diffPair(a, b any) []Row {
	var rows []Row
	diffConfigValue(reflect.ValueOf(a), reflect.ValueOf(b), "", &rows)
	return rows
}

func TestConfigsReportsSortedYAMLKeyedPaths(t *testing.T) {
	t.Parallel()
	a := &config.Config{}
	b := &config.Config{GOGC: new(int)}
	*b.GOGC = 75
	b.Cluster.BanTTL = time.Hour
	b.Routes = []config.Route{{}}

	rows := Configs(a, b)

	require.Len(t, rows, 3)
	assert.Equal(t, Row{Path: "cluster.ban_ttl", A: "0s", B: "1h0m0s"}, rows[0])
	assert.Equal(t, Row{Path: "gogc", A: "<unset>", B: "75"}, rows[1])
	assert.Equal(t, "routes[0]", rows[2].Path)
	assert.Equal(t, "<absent>", rows[2].A, "a route present on one side only is reported against <absent>")
}

func TestConfigsIdenticalHasNoRows(t *testing.T) {
	t.Parallel()
	assert.Empty(t, Configs(&config.Config{}, &config.Config{}))
}

func TestConfigsSkipsFieldsExcludedFromSerialization(t *testing.T) {
	t.Parallel()
	a := &config.Config{}
	b := &config.Config{Warnings: []*config.FieldError{{Path: "listen.data", Message: "moved"}}}

	assert.Empty(t, Configs(a, b), "warnings carry yaml:\"-\" and stay out of the diff")
}

func TestDiffConfigValuePointerPairs(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		a    *int
		b    *int
		want []Row
	}{
		{name: "both nil"},
		{name: "nil against set", b: new(int), want: []Row{{Path: "p", A: "<unset>", B: "0"}}},
		{name: "set against nil", a: new(int), want: []Row{{Path: "p", A: "0", B: "<unset>"}}},
		{name: "equal", a: new(int), b: new(int)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, diffPair(diffTop{P: tc.a}, diffTop{P: tc.b}))
		})
	}
}

func TestDiffConfigValueDereferencesPointers(t *testing.T) {
	t.Parallel()
	left, right := 7, 9

	assert.Equal(t, []Row{{Path: "p", A: "7", B: "9"}}, diffPair(diffTop{P: &left}, diffTop{P: &right}))
	assert.Equal(t, []Row{{Path: "ptr", A: "7", B: "9"}},
		diffPair(diffLeaf{Ptr: &left}, diffLeaf{Ptr: &right}))
}

func TestDiffConfigValueNestedPointer(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []Row{{Path: "inner", A: "<unset>", B: "{after}"}},
		diffPair(diffLeaf{}, diffLeaf{Inner: &diffInner{Plain: "after"}}))
	assert.Equal(t, []Row{{Path: "inner.plain", A: "before", B: "after"}},
		diffPair(diffLeaf{Inner: &diffInner{Plain: "before"}}, diffLeaf{Inner: &diffInner{Plain: "after"}}))
}

func TestDiffConfigStructNamingRules(t *testing.T) {
	t.Parallel()
	a := diffLeaf{
		Excluded: "before", hidden: true, Plain: "before", Tagged: "x", JSONKey: 1, Dur: time.Second,
	}
	b := diffLeaf{
		Excluded: "after", hidden: false, Plain: "after", Tagged: "y", JSONKey: 2, Dur: time.Minute,
	}

	assert.Equal(t, []Row{
		{Path: "plain", A: "before", B: "after"},
		{Path: "tagged", A: "x", B: "y"},
		{Path: "json_key", A: "1", B: "2"},
		{Path: "dur", A: "1s", B: "1m0s"},
	}, diffPair(a, b))
}

func TestDiffConfigStructNested(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []Row{{Path: "value.plain", A: "a", B: "b"}},
		diffPair(diffTop{Value: diffInner{Plain: "a"}}, diffTop{Value: diffInner{Plain: "b"}}))
}

func TestDiffConfigSlice(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		a    []string
		b    []string
		want []Row
	}{
		{name: "middle element differs", a: []string{"one", "two"}, b: []string{"one", "three"},
			want: []Row{{Path: "items[1]", A: "two", B: "three"}}},
		{name: "longer on the left", a: []string{"one", "two"}, b: []string{"one"},
			want: []Row{{Path: "items[1]", A: "two", B: "<absent>"}}},
		{name: "longer on the right", a: []string{"one"}, b: []string{"one", "two", "three"},
			want: []Row{{Path: "items[1]", A: "<absent>", B: "two"}, {Path: "items[2]", A: "<absent>", B: "three"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, diffPair(diffLeaf{Items: tc.a}, diffLeaf{Items: tc.b}))
		})
	}
}

func TestDiffConfigArrayElementDiffers(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []Row{{Path: "pair[1]", A: "0", B: "1"}},
		diffPair(diffLeaf{Pair: [2]int{0, 0}}, diffLeaf{Pair: [2]int{0, 1}}))
}

func TestDiffConfigMap(t *testing.T) {
	t.Parallel()
	a := map[string]int{"alpha": 1, "beta": 2, "gamma": 3}
	b := map[string]int{"beta": 2, "gamma": 4, "delta": 5}

	assert.Equal(t, []Row{
		{Path: "labels.alpha", A: "1", B: "<absent>"},
		{Path: "labels.delta", A: "<absent>", B: "5"},
		{Path: "labels.gamma", A: "3", B: "4"},
	}, diffPair(diffLeaf{Labels: a}, diffLeaf{Labels: b}))
}

func TestDiffConfigLeafDuration(t *testing.T) {
	t.Parallel()

	assert.Empty(t, diffPair(diffLeaf{Dur: time.Minute}, diffLeaf{Dur: time.Minute}))
	assert.Equal(t, []Row{{Path: "dur", A: "2m0s", B: "24h0m0s"}},
		diffPair(diffLeaf{Dur: 2 * time.Minute}, diffLeaf{Dur: 24 * time.Hour}))
	assert.Equal(t, []Row{{Path: "plaindur", A: "0s", B: "1h0m0s"}},
		diffPair(diffLeaf{}, diffLeaf{PlainDur: time.Hour}))
}

func TestFormatConfigValue(t *testing.T) {
	t.Parallel()
	set := 5
	duration := 2 * time.Minute
	cases := []struct {
		name string
		val  any
		want string
	}{
		{name: "nil pointer", val: (*int)(nil), want: "<unset>"},
		{name: "pointer", val: &set, want: "5"},
		{name: "pointer to duration", val: &duration, want: "2m0s"},
		{name: "duration", val: time.Hour, want: "1h0m0s"},
		{name: "string", val: "x", want: "x"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, formatConfigValue(reflect.ValueOf(tc.val)))
		})
	}
}

func TestConfigFieldName(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		tag  reflect.StructTag
		want string
	}{
		{name: "untagged", want: "maxsize"},
		{name: "yaml tag", tag: `yaml:"max_size,omitempty"`, want: "max_size"},
		{name: "json tag", tag: `json:"maxSize"`, want: "maxSize"},
		{name: "yaml dash", tag: `yaml:"-" json:"-"`, want: ""},
		{name: "json dash", tag: `json:"-"`, want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, configFieldName(reflect.StructField{Name: "MaxSize", Tag: tc.tag}))
		})
	}
}

func TestJoinConfigPath(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "cluster", joinConfigPath("", "cluster"))
	assert.Equal(t, "cluster.ban_ttl", joinConfigPath("cluster", "ban_ttl"))
}
