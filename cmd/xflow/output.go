package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

type rawJSON = json.RawMessage

func marshalCompact(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func normalizeValue(v any) (any, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func jsonSize(v any) int {
	data, err := json.Marshal(v)
	if err != nil {
		return 0
	}
	return len(data)
}

// emit runs the deterministic output pipeline: field projection, structural
// compaction, then formatting. Nothing is ever written to stdout on an error.
func (a *app) emit(value any) error {
	normalized, err := normalizeValue(value)
	if err != nil {
		return fmt.Errorf("encode output: %w", err)
	}
	if len(a.fields) > 0 {
		normalized, err = projectValue(normalized, a.fields)
		if err != nil {
			return err
		}
	}
	if a.maxBytes > 0 {
		normalized, err = compactToLimit(normalized, a.maxBytes)
		if err != nil {
			return err
		}
	}
	return a.render(normalized)
}

func (a *app) render(value any) error {
	format := a.outputFormat
	if format == "auto" {
		if a.stdoutTTY {
			format = "table"
		} else {
			format = "json"
		}
	}
	switch format {
	case "quiet":
		return a.renderQuiet(value)
	case "json":
		data, err := marshalCompact(value)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(a.stdout, string(data))
		return err
	case "jsonl":
		return a.renderJSONL(value)
	case "yaml":
		data, err := yaml.Marshal(value)
		if err != nil {
			return err
		}
		_, err = a.stdout.Write(data)
		return err
	case "table":
		return a.renderTable(value)
	default:
		return usageError(fmt.Sprintf("unsupported output format %q", format), "")
	}
}

func (a *app) renderQuiet(value any) error {
	items, _, ok := collectionOf(value)
	if !ok {
		if id := scalarIdentifier(value); id != "" {
			_, err := fmt.Fprintln(a.stdout, id)
			return err
		}
		if _, isMap := value.(map[string]any); isMap {
			return nil
		}
		if value != nil {
			data, err := marshalCompact(value)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(a.stdout, string(data))
			return err
		}
		return nil
	}
	for _, item := range items {
		id := scalarIdentifier(item)
		if id == "" {
			continue
		}
		if _, err := fmt.Fprintln(a.stdout, id); err != nil {
			return err
		}
	}
	return nil
}

func scalarIdentifier(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		if s, ok := v.(string); ok {
			return s
		}
		return ""
	}
	for _, key := range []string{"execution_id", "workflow_id", "id", "name", "runner_id", "token_id"} {
		if s, ok := m[key].(string); ok && s != "" {
			return s
		}
	}
	return ""
}

func (a *app) renderJSONL(value any) error {
	items, _, ok := collectionOf(value)
	if !ok {
		data, err := marshalCompact(value)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(a.stdout, string(data))
		return err
	}
	for _, item := range items {
		data, err := marshalCompact(item)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintln(a.stdout, string(data)); err != nil {
			return err
		}
	}
	return nil
}

func (a *app) renderTable(value any) error {
	items, _, ok := collectionOf(value)
	if !ok {
		m, isMap := value.(map[string]any)
		if !isMap {
			data, err := marshalCompact(value)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(a.stdout, string(data))
			return err
		}
		tw := tabwriter.NewWriter(a.stdout, 0, 0, 2, ' ', 0)
		if _, err := fmt.Fprintln(tw, "FIELD\tVALUE"); err != nil {
			return err
		}
		for _, key := range orderedKeys(m, nil) {
			if _, err := fmt.Fprintf(tw, "%s\t%s\n", key, tableCell(m[key])); err != nil {
				return err
			}
		}
		return tw.Flush()
	}
	if len(items) == 0 {
		return nil
	}
	rows := make([]map[string]any, 0, len(items))
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			data, err := marshalCompact(item)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(a.stdout, string(data))
			return err
		}
		rows = append(rows, m)
	}
	columns := orderedKeys(rows[0], a.fieldNames)
	tw := tabwriter.NewWriter(a.stdout, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, joinUpper(columns)); err != nil {
		return err
	}
	for _, row := range rows {
		cells := make([]string, len(columns))
		for i, col := range columns {
			cells[i] = tableCell(row[col])
		}
		if _, err := fmt.Fprintln(tw, strings.Join(cells, "\t")); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func orderedKeys(m map[string]any, preferred []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(m))
	for _, key := range preferred {
		if _, ok := m[key]; ok && !seen[key] {
			seen[key] = true
			out = append(out, key)
		}
	}
	rest := make([]string, 0, len(m))
	for key := range m {
		if !seen[key] {
			rest = append(rest, key)
		}
	}
	sort.Strings(rest)
	return append(out, rest...)
}

func joinUpper(columns []string) string {
	upper := make([]string, len(columns))
	for i, c := range columns {
		upper[i] = strings.ToUpper(c)
	}
	return strings.Join(upper, "\t")
}

func tableCell(v any) string {
	switch t := v.(type) {
	case nil:
		return "-"
	case string:
		return t
	case json.Number:
		return t.String()
	case bool:
		return strconv.FormatBool(t)
	default:
		data, err := marshalCompact(t)
		if err != nil {
			return fmt.Sprint(t)
		}
		return string(data)
	}
}

// collectionOf returns the elements of a list-shaped response and the key
// holding them ({list,total} or {entries,next_cursor}).
func collectionOf(v any) ([]any, string, bool) {
	m, ok := v.(map[string]any)
	if !ok {
		if arr, ok := v.([]any); ok {
			return arr, "", true
		}
		return nil, "", false
	}
	for _, key := range []string{"list", "entries"} {
		if raw, ok := m[key]; ok {
			if arr, ok := raw.([]any); ok {
				return arr, key, true
			}
		}
	}
	return nil, "", false
}

// ---- field projection -------------------------------------------------

type fieldSpec struct {
	path  []string
	label string
}

func parseFieldList(raw string) ([][]string, []string, error) {
	parts, err := splitFieldList(raw)
	if err != nil {
		return nil, nil, usageWithCause("invalid --fields", err)
	}
	paths := make([][]string, 0, len(parts))
	names := make([]string, 0, len(parts))
	for _, part := range parts {
		path, err := parseFieldPath(part)
		if err != nil {
			return nil, nil, usageWithCause(fmt.Sprintf("invalid --fields entry %q", part), err)
		}
		if len(path) == 0 {
			return nil, nil, usageError("empty --fields entry", "")
		}
		paths = append(paths, path)
		names = append(names, path[0])
	}
	return paths, names, nil
}

func splitFieldList(raw string) ([]string, error) {
	var out []string
	var b strings.Builder
	inQuote := rune(0)
	depth := 0
	for _, r := range raw {
		switch {
		case inQuote != 0:
			b.WriteRune(r)
			if r == inQuote {
				inQuote = 0
			}
		case r == '"' || r == '\'':
			inQuote = r
			b.WriteRune(r)
		case r == '[':
			depth++
			b.WriteRune(r)
		case r == ']':
			depth--
			b.WriteRune(r)
		case r == ',' && depth == 0:
			part := strings.TrimSpace(b.String())
			if part != "" {
				out = append(out, part)
			}
			b.Reset()
		default:
			b.WriteRune(r)
		}
	}
	if inQuote != 0 || depth != 0 {
		return nil, fmt.Errorf("unbalanced quotes or brackets")
	}
	if part := strings.TrimSpace(b.String()); part != "" {
		out = append(out, part)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no fields")
	}
	return out, nil
}

func parseFieldPath(raw string) ([]string, error) {
	var out []string
	i := 0
	s := strings.TrimSpace(raw)
	for i < len(s) {
		switch s[i] {
		case '.':
			i++
			continue
		case '[':
			end := strings.IndexByte(s[i:], ']')
			if end < 0 {
				return nil, fmt.Errorf("unclosed [")
			}
			inner := strings.TrimSpace(s[i+1 : i+end])
			inner = strings.Trim(inner, `"'`)
			if inner == "" {
				return nil, fmt.Errorf("empty bracket selector")
			}
			out = append(out, inner)
			i += end + 1
		default:
			start := i
			for i < len(s) && s[i] != '.' && s[i] != '[' {
				i++
			}
			part := strings.TrimSpace(s[start:i])
			if part != "" {
				out = append(out, part)
			}
		}
	}
	return out, nil
}

func projectValue(v any, paths [][]string) (any, error) {
	m, ok := v.(map[string]any)
	if ok {
		if items, key, isList := collectionOf(m); isList {
			projected := make([]any, 0, len(items))
			for _, item := range items {
				p, err := projectOne(item, paths)
				if err != nil {
					return nil, err
				}
				projected = append(projected, p)
			}
			out := map[string]any{}
			for k, val := range m {
				out[k] = val
			}
			out[key] = projected
			return out, nil
		}
		return projectOne(m, paths)
	}
	if arr, ok := v.([]any); ok {
		out := make([]any, 0, len(arr))
		for _, item := range arr {
			p, err := projectOne(item, paths)
			if err != nil {
				return nil, err
			}
			out = append(out, p)
		}
		return out, nil
	}
	return v, nil
}

func projectOne(item any, paths [][]string) (any, error) {
	if _, ok := item.(map[string]any); !ok {
		return nil, usageError("--fields needs object-shaped response elements", "The response element is not an object; drop --fields.")
	}
	out := map[string]any{}
	for _, path := range paths {
		projected, err := applyPath(item, path)
		if err != nil {
			return nil, err
		}
		mergeProjected(out, projected)
	}
	return out, nil
}

func mergeProjected(dst, src any) {
	dm, ok := dst.(map[string]any)
	if !ok {
		return
	}
	sm, ok := src.(map[string]any)
	if !ok {
		return
	}
	for k, v := range sm {
		if existing, ok := dm[k].(map[string]any); ok {
			if incoming, ok := v.(map[string]any); ok {
				mergeProjected(existing, incoming)
				continue
			}
		}
		dm[k] = v
	}
}

func applyPath(src any, path []string) (any, error) {
	if len(path) == 0 {
		return src, nil
	}
	segment := path[0]
	rest := path[1:]
	switch node := src.(type) {
	case map[string]any:
		if segment == "*" {
			out := map[string]any{}
			for _, key := range sortedMapKeys(node) {
				value, err := applyPath(node[key], rest)
				if err != nil {
					return nil, err
				}
				out[key] = value
			}
			return out, nil
		}
		value, ok := node[segment]
		if !ok {
			return nil, usageError(fmt.Sprintf("unknown field %q", segment),
				"Available fields: "+strings.Join(sortedMapKeys(node), ", ")+".")
		}
		projected, err := applyPath(value, rest)
		if err != nil {
			return nil, err
		}
		return map[string]any{segment: projected}, nil
	case []any:
		if segment == "*" {
			out := make([]any, 0, len(node))
			for _, item := range node {
				projected, err := applyPath(item, rest)
				if err != nil {
					return nil, err
				}
				out = append(out, projected)
			}
			return map[string]any{"*": out}, nil
		}
		for _, item := range node {
			if m, ok := item.(map[string]any); ok {
				if name, _ := m["name"].(string); name == segment {
					projected, err := applyPath(m, rest)
					if err != nil {
						return nil, err
					}
					return map[string]any{segment: projected}, nil
				}
				if id, _ := m["id"].(string); id == segment {
					projected, err := applyPath(m, rest)
					if err != nil {
						return nil, err
					}
					return map[string]any{segment: projected}, nil
				}
			}
		}
		return nil, usageError(fmt.Sprintf("unknown field %q", segment), "The array contains no element with that name or id.")
	default:
		return nil, usageError(fmt.Sprintf("cannot project %q through a scalar", segment), "")
	}
}

func sortedMapKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// ---- structural compaction -------------------------------------------

type pathSeg struct {
	key     string
	index   int
	isIndex bool
}

type candidate struct {
	path    []pathSeg
	size    int
	preview string
}

var protectedKeys = map[string]bool{
	"id": true, "execution_id": true, "workflow_id": true, "workflow_version": true,
	"definition_hash": true, "name": true, "status": true, "code": true,
	"message": true, "error": true, "retryable": true, "trace_id": true,
	"total": true, "next_cursor": true, "created_at": true, "updated_at": true,
	"started_at": true, "finished_at": true, "revision": true, "paused": true,
	"orphaned": true, "overridden": true, "success": true, "queue_position": true,
	"duplicate": true, "accepted": true, "hint": true, "details": false,
	"_truncated": true, "_original_bytes": true, "_preview": true, "_truncation": true,
}

func compactToLimit(value any, limit int) (any, error) {
	if jsonSize(value) <= limit {
		return value, nil
	}
	working, err := normalizeValue(value)
	if err != nil {
		return nil, err
	}

	candidates := collectCandidates(working, nil)
	sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].size > candidates[j].size })
	for _, cand := range candidates {
		replacement := map[string]any{
			"_truncated":      true,
			"_original_bytes": cand.size,
			"_preview":        cand.preview,
		}
		working = replaceAt(working, cand.path, replacement)
		if jsonSize(working) <= limit {
			return working, nil
		}
	}

	working, err = truncateCollection(working, limit)
	if err != nil {
		return nil, err
	}
	if jsonSize(working) > limit {
		return nil, usageError(fmt.Sprintf("--max-bytes %d is too small for the protected response skeleton", limit),
			"Increase --max-bytes, or narrow the response with --fields, --limit, or --nodes.")
	}
	return working, nil
}

func collectCandidates(v any, path []pathSeg) []candidate {
	var out []candidate
	switch node := v.(type) {
	case map[string]any:
		for _, key := range sortedMapKeys(node) {
			child := node[key]
			childPath := append(append([]pathSeg(nil), path...), pathSeg{key: key})
			if key == "nodes" || key == "list" || key == "entries" {
				out = append(out, collectCandidates(child, childPath)...)
				continue
			}
			if protectedKeys[key] {
				if isContainer(child) {
					out = append(out, collectCandidates(child, childPath)...)
				}
				continue
			}
			size := jsonSize(child)
			if size > 128 {
				out = append(out, candidate{path: childPath, size: size, preview: previewOf(child)})
				continue
			}
			out = append(out, collectCandidates(child, childPath)...)
		}
	case []any:
		for i, child := range node {
			childPath := append(append([]pathSeg(nil), path...), pathSeg{index: i, isIndex: true})
			if isContainer(child) {
				out = append(out, collectCandidates(child, childPath)...)
			} else if jsonSize(child) > 128 {
				out = append(out, candidate{path: childPath, size: jsonSize(child), preview: previewOf(child)})
			}
		}
	}
	return out
}

func isContainer(v any) bool {
	switch v.(type) {
	case map[string]any, []any:
		return true
	default:
		return false
	}
}

func previewOf(v any) string {
	if s, ok := v.(string); ok {
		return truncateRunes(s, 48)
	}
	data, err := marshalCompact(v)
	if err != nil {
		return ""
	}
	return truncateRunes(string(data), 48)
}

func truncateRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	runes := []rune(s)
	return string(runes[:n]) + "…"
}

func replaceAt(root any, path []pathSeg, replacement any) any {
	if len(path) == 0 {
		return replacement
	}
	switch node := root.(type) {
	case map[string]any:
		key := path[0].key
		if len(path) == 1 {
			node[key] = replacement
			return node
		}
		if child, ok := node[key]; ok {
			node[key] = replaceAt(child, path[1:], replacement)
		}
		return node
	case []any:
		if path[0].isIndex && path[0].index >= 0 && path[0].index < len(node) {
			if len(path) == 1 {
				node[path[0].index] = replacement
			} else {
				node[path[0].index] = replaceAt(node[path[0].index], path[1:], replacement)
			}
		}
		return node
	default:
		return root
	}
}

func truncateCollection(value any, limit int) (any, error) {
	m, ok := value.(map[string]any)
	if !ok {
		if arr, ok := value.([]any); ok {
			return truncateArray(arr, limit), nil
		}
		return value, nil
	}
	for _, key := range []string{"list", "entries"} {
		raw, ok := m[key].([]any)
		if !ok {
			continue
		}
		original := len(raw)
		total := original
		if n, ok := m["total"].(json.Number); ok {
			if i, err := n.Int64(); err == nil {
				total = int(i)
			}
		}
		if total < original {
			total = original
		}
		for len(raw) > 0 && jsonSize(m) > limit {
			keep := len(raw) / 2
			if keep < 1 {
				keep = 1
			}
			raw = raw[:keep]
			m[key] = raw
			m["_truncation"] = map[string]any{
				"truncated":      true,
				"shown":          len(raw),
				"total":          total,
				"original_bytes": jsonSize(value),
				"hint":           "narrow with --limit, --fields, or --nodes",
			}
		}
		return m, nil
	}
	return value, nil
}

func truncateArray(arr []any, limit int) []any {
	for len(arr) > 0 && jsonSize(arr) > limit {
		keep := len(arr) / 2
		if keep < 1 {
			keep = 1
		}
		arr = arr[:keep]
	}
	return arr
}

// writeJSONLines is retained for the storage-direct command reports.
func writeJSONLines(w io.Writer, value any) error {
	data, err := marshalCompact(value)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, string(data))
	return err
}
