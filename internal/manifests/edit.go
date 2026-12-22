/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package manifests

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"

	yamlv4 "go.yaml.in/yaml/v4"
	"sigs.k8s.io/yaml"
)

// The places a change could be made in. A file is a human's, with its comments, its order and its
// quotes, and every byte beside the change stays as it is.

// Set is a function for Change that sets a field of a spec.
func Set(value any, fields ...string) func(map[string]any) error {
	return func(spec map[string]any) error {
		for _, field := range fields[:len(fields)-1] {
			inner, ok := spec[field].(map[string]any)
			if !ok {
				if spec[field] != nil {
					return fmt.Errorf("%s is no mapping", field)
				}

				inner = map[string]any{}
				spec[field] = inner
			}

			spec = inner
		}

		spec[fields[len(fields)-1]] = value

		return nil
	}
}

// Add is a function for Change that appends an item to a list of a spec.
func Add(item any, field string) func(map[string]any) error {
	return func(spec map[string]any) error {
		list, ok := spec[field].([]any)
		if !ok && spec[field] != nil {
			return fmt.Errorf("%s is no list", field)
		}

		spec[field] = append(slices.Clone(list), item)

		return nil
	}
}

// Occurrences are the places a version is written: each time a file says it, as a word of its
// own, with it replaced. One in a comment, or of something else, is found too. What is built with
// it tells them apart.
func Occurrences(tree Tree, from, to string) []Candidate {
	var out []Candidate

	if from == "" {
		return nil
	}

	for _, name := range tree.Files() {
		if !IsYAML(name) && !strings.HasSuffix(name, ".json") {
			continue
		}

		content := tree[name]

		for at := 0; ; {
			i := bytes.Index(content[at:], []byte(from))
			if i < 0 {
				break
			}

			begin, end := at+i, at+i+len(from)
			at = end

			if !word(content, begin, end) {
				continue
			}

			out = append(out, Candidate{
				File: name, Line: 1 + bytes.Count(content[:begin], []byte("\n")),
				Content: slices.Concat(content[:begin], []byte(to), content[end:]),
			})
		}
	}

	return out
}

// word reports whether content[begin:end] is a version of its own, and no part of a longer one:
// v1.14 is not written in v1.14.2.
func word(content []byte, begin, end int) bool {
	part := func(c byte) bool {
		return c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_' || c == '-' || c == '+'
	}

	if begin > 0 && (part(content[begin-1]) || content[begin-1] == '.') {
		return false
	}

	if end < len(content) && part(content[end]) {
		return false
	}

	return end+1 >= len(content) || content[end] != '.' || !part(content[end+1])
}

// Insert is the places a field of a spec that is not written yet could be: every document of the
// kind, with the field at the end of the mapping it belongs in. A mapping written inline, other
// than an empty one, is not added to.
func Insert(tree Tree, kind string, value any, fields ...string) []Candidate {
	return edit(tree, kind, func(doc []byte) ([]byte, int, error) {
		return insert(doc, append([]string{"spec"}, fields...), value)
	})
}

// Append is the places an item of a list of a spec could be added.
func Append(tree Tree, kind string, item any, field string) []Candidate {
	return edit(tree, kind, func(doc []byte) ([]byte, int, error) {
		return appendItem(doc, []string{"spec", field}, item)
	})
}

// edit is a candidate for every document of one of the operator's kinds that fn could change.
func edit(tree Tree, kind string, fn func(doc []byte) ([]byte, int, error)) []Candidate {
	var out []Candidate

	for _, name := range tree.Files() {
		if !IsYAML(name) {
			continue
		}

		content := tree[name]

		for _, part := range parts(content) {
			doc := content[part[0]:part[1]]
			if ourKind(doc) != kind {
				continue
			}

			changed, line, err := fn(doc)
			if err != nil {
				continue
			}

			out = append(out, Candidate{
				File: name, Line: bytes.Count(content[:part[0]], []byte("\n")) + line,
				Content: slices.Concat(content[:part[0]], changed, content[part[1]:]),
			})
		}
	}

	return out
}

// parts are where the documents of a file begin and end. A line that begins with --- separates
// them, as for the reader the validate check splits a file with.
func parts(content []byte) [][2]int {
	var (
		out   [][2]int
		begin int
	)

	for at := 0; at < len(content); {
		end := len(content)
		if i := bytes.IndexByte(content[at:], '\n'); i >= 0 {
			end = at + i + 1
		}

		if bytes.HasPrefix(content[at:end], []byte("---")) {
			out = append(out, [2]int{begin, at})
			begin = end
		}

		at = end
	}

	return append(out, [2]int{begin, len(content)})
}

var errNotHere = errors.New("it cannot be written here")

// lines are a document's, without their ends, and with what comes after the last end if that is
// anything.
type lines []string

func split(doc []byte) lines { return strings.Split(strings.TrimSuffix(string(doc), "\n"), "\n") }

func (l lines) join() []byte { return []byte(strings.Join(l, "\n") + "\n") }

// insert adds lines, ended as the ones there are.
func (l lines) insert(after int, more ...string) lines {
	if strings.HasSuffix(l[0], "\r") {
		more = slices.Clone(more)
		for i := range more {
			more[i] += "\r"
		}
	}

	return slices.Insert(slices.Clone(l), after, more...)
}

func indentOf(line string) int { return len(line) - len(strings.TrimLeft(line, " ")) }

// field is a key of a mapping and its value.
type field struct{ key, value *yamlv4.Node }

func child(node *yamlv4.Node, key string) *field {
	if node.Kind != yamlv4.MappingNode {
		return nil
	}

	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key {
			return &field{node.Content[i], node.Content[i+1]}
		}
	}

	return nil
}

func root(doc []byte) (*yamlv4.Node, error) {
	var node yamlv4.Node
	if err := yamlv4.Unmarshal(doc, &node); err != nil || node.Kind != yamlv4.DocumentNode || len(node.Content) != 1 {
		return nil, errNotHere
	}

	return node.Content[0], nil
}

// render writes a value as the lines of a block, indented.
func render(value any, indent int) ([]string, error) {
	raw, err := yaml.Marshal(value)
	if err != nil {
		return nil, err
	}

	out := split(raw)
	for i, line := range out {
		if line != "" {
			out[i] = strings.Repeat(" ", indent) + line
		}
	}

	return out, nil
}

// end is the number of lines up to the end of the block that a key at a line begins: the lines
// after it that are indented further, or are the items of its list. Empty lines at the end are no
// part of it.
func (l lines) end(line, indent int) int {
	at := line

	for i := line; i < len(l); i++ {
		text := strings.TrimSpace(l[i])
		if text == "" {
			continue
		}

		if n := indentOf(l[i]); n > indent || n == indent && (text == "-" || strings.HasPrefix(text, "- ")) {
			at = i + 1

			continue
		}

		break
	}

	return at
}

// insert writes a value at a path of keys whose last part is not there yet.
func insert(doc []byte, path []string, value any) ([]byte, int, error) {
	node, err := root(doc)
	if err != nil {
		return nil, 0, err
	}

	var parent *field

	at := 0

	for ; at < len(path); at++ {
		next := child(node, path[at])
		if next == nil {
			break
		}

		node, parent = next.value, next
	}

	if at == len(path) {
		return nil, 0, errNotHere
	}

	for i := len(path) - 1; i > at; i-- {
		value = map[string]any{path[i]: value}
	}

	value = map[string]any{path[at]: value}
	text := split(doc)

	switch {
	case node.Kind == yamlv4.MappingNode && len(node.Content) > 0 && node.Style&yamlv4.FlowStyle == 0:
		indent := node.Content[0].Column - 1

		more, err := render(value, indent)
		if err != nil {
			return nil, 0, err
		}

		last := node.Content[len(node.Content)-2]
		line := text.end(last.Line, indent)

		return text.insert(line, more...).join(), line + 1, nil
	case parent == nil:
		return nil, 0, errNotHere
	default:
		return fill(text, parent, node, value)
	}
}

// fill writes a value in the place of an empty one: nothing, {} or [].
func fill(text lines, parent *field, node *yamlv4.Node, value any) ([]byte, int, error) {
	if len(node.Content) > 0 || node.Kind == yamlv4.ScalarNode && node.Tag != "!!null" ||
		node.Kind == yamlv4.AliasNode || node.Anchor != "" || parent.key.Line != node.Line && node.Line != 0 {
		return nil, 0, errNotHere
	}

	line := text[parent.key.Line-1]
	head := line[:min(len(line), parent.key.Column-1+len(parent.key.Value))]
	rest, comment, _ := strings.Cut(strings.TrimPrefix(line[len(head):], ":"), "#")

	if !strings.HasPrefix(line[len(head):], ":") || !slices.Contains([]string{"", "{}", "[]", "null", "~"}, strings.TrimSpace(rest)) {
		return nil, 0, errNotHere
	}

	head += ":"
	if comment != "" {
		head += "  #" + comment
	}

	more, err := render(value, parent.key.Column-1+2)
	if err != nil {
		return nil, 0, err
	}

	out := slices.Clone(text)
	out[parent.key.Line-1] = head

	return out.insert(parent.key.Line, more...).join(), parent.key.Line + 1, nil
}

// appendItem writes an item at the end of a list, and the list where there is none.
func appendItem(doc []byte, path []string, item any) ([]byte, int, error) {
	node, err := root(doc)
	if err != nil {
		return nil, 0, err
	}

	var list *field

	for _, key := range path {
		if list = child(node, key); list == nil {
			return insert(doc, path, []any{item})
		}

		node = list.value
	}

	text := split(doc)

	if len(node.Content) == 0 {
		return fill(text, list, node, []any{item})
	}

	if node.Kind != yamlv4.SequenceNode || node.Style&yamlv4.FlowStyle != 0 {
		return nil, 0, errNotHere
	}

	// An item's column is its content's; the dash is where the first line of the list says.
	dash := indentOf(text[node.Line-1])

	more, err := render([]any{item}, dash)
	if err != nil {
		return nil, 0, err
	}

	line := text.end(list.key.Line, list.key.Column-1)

	return text.insert(line, more...).join(), line + 1, nil
}

// Note is a line of a comment that offers something to list, and why.
type Note struct{ Item, Why string }

// Offer writes items into a file as a comment, for a human to uncomment: at the end of the
// mapping that holds the field of a spec whose key is on a line, as a list under a name. Where
// that list exists they go behind its items. It returns false where the file has no place for it.
func Offer(content []byte, line int, name, intro string, notes []Note) ([]byte, bool) {
	for _, part := range parts(content) {
		first := bytes.Count(content[:part[0]], []byte("\n"))
		doc := content[part[0]:part[1]]

		if ourKind(doc) == "" || line <= first || line > first+bytes.Count(doc, []byte("\n"))+1 {
			continue
		}

		changed, ok := offer(doc, line-first, name, intro, notes)
		if !ok {
			return content, false
		}

		return slices.Concat(content[:part[0]], changed, content[part[1]:]), true
	}

	return content, false
}

func offer(doc []byte, line int, name, intro string, notes []Note) ([]byte, bool) {
	top, err := root(doc)
	if err != nil {
		return nil, false
	}

	spec := child(top, "spec")
	if spec == nil {
		return nil, false
	}

	versions := child(spec.value, "versions")
	if versions == nil || versions.value.Kind != yamlv4.MappingNode || versions.value.Style&yamlv4.FlowStyle != 0 ||
		!slices.ContainsFunc(versions.value.Content, func(n *yamlv4.Node) bool { return n.Line == line }) {
		return nil, false
	}

	text := split(doc)
	indent := versions.value.Content[0].Column - 1
	pad := strings.Repeat(" ", indent)
	more := []string{pad + "# " + intro}
	last := versions.value.Content[len(versions.value.Content)-2]
	at := text.end(last.Line, indent)

	if list := child(versions.value, name); list == nil {
		more = append(more, pad+"# "+name+":")
	} else {
		if list.value.Kind != yamlv4.SequenceNode || list.value.Style&yamlv4.FlowStyle != 0 || len(list.value.Content) == 0 {
			return nil, false
		}

		at = text.end(list.key.Line, indent)
		pad = strings.Repeat(" ", indentOf(text[list.value.Line-1]))
		more[0] = pad + "# " + intro
	}

	for _, n := range notes {
		more = append(more, pad+"# - "+n.Item+"  # "+strings.Join(strings.Fields(n.Why), " "))
	}

	return text.insert(at, more...).join(), true
}
