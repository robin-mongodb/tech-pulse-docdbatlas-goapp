package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

const alnum = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

type Schema struct {
	Fields  []namedField
	Indexes []bson.D
}

type namedField struct {
	Name string
	Gen  func(*rand.Rand) any
}

func (s *Schema) Document(r *rand.Rand) bson.M {
	doc := bson.M{}
	for _, f := range s.Fields {
		doc[f.Name] = f.Gen(r)
	}
	return doc
}

func LoadSchema(path string) (*Schema, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	var raw struct {
		Fields  json.RawMessage   `json:"fields"`
		Indexes []json.RawMessage `json:"indexes"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if len(raw.Fields) == 0 {
		return nil, fmt.Errorf("%s: 'fields' is required", path)
	}
	fields, err := parseFields(raw.Fields)
	if err != nil {
		return nil, err
	}
	indexes, err := parseIndexes(raw.Indexes)
	if err != nil {
		return nil, err
	}
	s := &Schema{Fields: fields, Indexes: indexes}
	if err := s.validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

// validate catches breakages the per-field parsers can't: duplicate names,
// indexes pointing at missing fields, and generators that emit BSON the
// driver can't marshal. A dry-run document is produced with a fixed seed so
// failures reproduce.
func (s *Schema) validate() error {
	seen := map[string]bool{}
	for _, f := range s.Fields {
		if f.Name == "" {
			return fmt.Errorf("field with empty name")
		}
		if seen[f.Name] {
			return fmt.Errorf("duplicate field %q", f.Name)
		}
		seen[f.Name] = true
	}

	doc := s.Document(rand.New(rand.NewSource(1)))
	if _, err := bson.Marshal(doc); err != nil {
		return fmt.Errorf("sample document does not marshal to BSON: %w", err)
	}

	for i, idx := range s.Indexes {
		if len(idx) == 0 {
			return fmt.Errorf("index %d: empty key spec", i)
		}
		for _, e := range idx {
			root := strings.SplitN(e.Key, ".", 2)[0]
			if !seen[root] {
				return fmt.Errorf("index %d: key %q references unknown field %q", i, e.Key, root)
			}
		}
	}
	return nil
}

func parseFields(data json.RawMessage) ([]namedField, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, fmt.Errorf("fields must be a JSON object")
	}
	var out []namedField
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		name := tok.(string)
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, err
		}
		gen, err := parseGenerator(raw)
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", name, err)
		}
		out = append(out, namedField{Name: name, Gen: gen})
	}
	return out, nil
}

type rawField struct {
	Type        string          `json:"type"`
	Size        int             `json:"size"`
	Min         *float64        `json:"min"`
	Max         *float64        `json:"max"`
	Decimals    *int            `json:"decimals"`
	Probability *float64        `json:"probability"`
	Values      []any           `json:"values"`
	Value       any             `json:"value"`
	WithinLast  string          `json:"within_last"`
	Fields      json.RawMessage `json:"fields"`
	Of          string          `json:"of"`
}

func parseGenerator(raw json.RawMessage) (func(*rand.Rand) any, error) {
	var f rawField
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}

	switch f.Type {
	case "string":
		if f.Size <= 0 {
			return nil, fmt.Errorf("string: 'size' must be > 0")
		}
		size := f.Size
		return func(r *rand.Rand) any {
			b := make([]byte, size)
			for i := range b {
				b[i] = alnum[r.Intn(len(alnum))]
			}
			return string(b)
		}, nil

	case "int":
		if f.Min == nil || f.Max == nil {
			return nil, fmt.Errorf("int: 'min' and 'max' required")
		}
		min, max := int(*f.Min), int(*f.Max)
		if max < min {
			return nil, fmt.Errorf("int: max < min")
		}
		return func(r *rand.Rand) any { return min + r.Intn(max-min+1) }, nil

	case "float":
		if f.Min == nil || f.Max == nil {
			return nil, fmt.Errorf("float: 'min' and 'max' required")
		}
		min, max := *f.Min, *f.Max
		d := 0
		if f.Decimals != nil {
			d = *f.Decimals
		}
		return func(r *rand.Rand) any { return roundTo(min+r.Float64()*(max-min), d) }, nil

	case "bool":
		p := 0.5
		if f.Probability != nil {
			p = *f.Probability
		}
		return func(r *rand.Rand) any { return r.Float64() < p }, nil

	case "enum":
		if len(f.Values) == 0 {
			return nil, fmt.Errorf("enum: 'values' required")
		}
		vals := f.Values
		return func(r *rand.Rand) any { return vals[r.Intn(len(vals))] }, nil

	case "constant":
		v := f.Value
		return func(r *rand.Rand) any { return v }, nil

	case "timestamp":
		if f.WithinLast == "" {
			return nil, fmt.Errorf("timestamp: 'within_last' required")
		}
		d, err := time.ParseDuration(f.WithinLast)
		if err != nil {
			return nil, fmt.Errorf("timestamp: invalid within_last %q: %w", f.WithinLast, err)
		}
		return func(r *rand.Rand) any {
			return time.Now().UTC().Add(-time.Duration(r.Int63n(int64(d))))
		}, nil

	case "object":
		if len(f.Fields) == 0 {
			return nil, fmt.Errorf("object: 'fields' required")
		}
		subFields, err := parseFields(f.Fields)
		if err != nil {
			return nil, err
		}
		return func(r *rand.Rand) any {
			m := bson.M{}
			for _, sf := range subFields {
				m[sf.Name] = sf.Gen(r)
			}
			return m
		}, nil

	case "array":
		return parseArrayGen(f)
	}
	return nil, fmt.Errorf("unknown type %q", f.Type)
}

func parseArrayGen(f rawField) (func(*rand.Rand) any, error) {
	switch f.Of {
	case "string":
		if len(f.Values) == 0 {
			return nil, fmt.Errorf("array of string: 'values' required")
		}
		vals := make([]string, len(f.Values))
		for i, v := range f.Values {
			s, ok := v.(string)
			if !ok {
				return nil, fmt.Errorf("array of string: values must be strings")
			}
			vals[i] = s
		}
		return func(r *rand.Rand) any {
			n := 1 + r.Intn(len(vals))
			perm := r.Perm(len(vals))[:n]
			out := make([]string, n)
			for i, idx := range perm {
				out[i] = vals[idx]
			}
			return out
		}, nil

	case "number":
		if f.Min == nil || f.Max == nil {
			return nil, fmt.Errorf("array of number: 'min' and 'max' required")
		}
		if f.Decimals != nil {
			min, max, d := *f.Min, *f.Max, *f.Decimals
			return func(r *rand.Rand) any {
				n := 2 + r.Intn(7)
				out := make([]float64, n)
				for i := range out {
					out[i] = roundTo(min+r.Float64()*(max-min), d)
				}
				return out
			}, nil
		}
		min, max := int(*f.Min), int(*f.Max)
		if max < min {
			return nil, fmt.Errorf("array of number: max < min")
		}
		return func(r *rand.Rand) any {
			n := 2 + r.Intn(7)
			out := make([]int, n)
			for i := range out {
				out[i] = min + r.Intn(max-min+1)
			}
			return out
		}, nil
	}
	return nil, fmt.Errorf("array: 'of' must be \"string\" or \"number\"")
}

func parseIndexes(raws []json.RawMessage) ([]bson.D, error) {
	out := make([]bson.D, 0, len(raws))
	for i, raw := range raws {
		d := bson.D{}
		dec := json.NewDecoder(bytes.NewReader(raw))
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("index %d: %w", i, err)
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '{' {
			return nil, fmt.Errorf("index %d: must be a JSON object", i)
		}
		for dec.More() {
			tok, err := dec.Token()
			if err != nil {
				return nil, fmt.Errorf("index %d: %w", i, err)
			}
			key := tok.(string)
			var v int
			if err := dec.Decode(&v); err != nil {
				return nil, fmt.Errorf("index %d key %q: value must be 1 or -1: %w", i, key, err)
			}
			if v != 1 && v != -1 {
				return nil, fmt.Errorf("index %d key %q: value must be 1 or -1, got %d", i, key, v)
			}
			d = append(d, bson.E{Key: key, Value: v})
		}
		out = append(out, d)
	}
	return out, nil
}

func roundTo(v float64, d int) float64 {
	if d <= 0 {
		return math.Round(v)
	}
	p := math.Pow(10, float64(d))
	return math.Round(v*p) / p
}
