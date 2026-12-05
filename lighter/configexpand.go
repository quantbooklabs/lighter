// Package configexpand decodes a YAML config file while expanding ${...}
// references inside string values.
//
// Supported forms (only inside values, never keys or comments):
//
//	${NAME}            environment variable; startup fails if unset or empty
//	${NAME:-fallback}  environment variable, or the literal fallback when unset or empty
//	${file:/path}      contents of a file (one trailing newline trimmed), e.g. a Docker secret
//	$$                 a literal $
//
// A bare $NAME, or a $ followed by anything but { or $, stays literal, so
// passwords such as "pa$word" are untouched.
//
// This file is self-contained and is kept identical (apart from the package
// clause) across every Quantbook service.
package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Decode parses data as YAML into out, expanding ${...} references in string
// values first. Like yaml.Decoder.Decode it returns io.EOF for an empty
// document.
func Decode(data []byte, out any) error {
	var doc yaml.Node
	if err := yaml.NewDecoder(bytes.NewReader(data)).Decode(&doc); err != nil {
		return err
	}
	if err := expandNode(&doc); err != nil {
		return err
	}
	return doc.Decode(out)
}

// DecodeReader is Decode over everything r yields.
func DecodeReader(r io.Reader, out any) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	return Decode(data, out)
}

// HasReference reports whether a raw (unexpanded) value contains ${...} or $$
// and therefore means something other than itself.
func HasReference(raw string) bool {
	return strings.Contains(raw, "${") || strings.Contains(raw, "$$")
}

func expandNode(n *yaml.Node) error {
	switch n.Kind {
	case yaml.DocumentNode, yaml.SequenceNode:
		for _, c := range n.Content {
			if err := expandNode(c); err != nil {
				return err
			}
		}
	case yaml.MappingNode:
		// Content alternates key, value: expand values only.
		for i := 1; i < len(n.Content); i += 2 {
			if err := expandNode(n.Content[i]); err != nil {
				return err
			}
		}
	case yaml.ScalarNode:
		if n.ShortTag() != "!!str" || !HasReference(n.Value) {
			return nil
		}
		v, err := Expand(n.Value)
		if err != nil {
			return fmt.Errorf("config line %d: %w", n.Line, err)
		}
		n.Value = v
		if n.Style&(yaml.DoubleQuotedStyle|yaml.SingleQuotedStyle|yaml.LiteralStyle|yaml.FoldedStyle) == 0 {
			// Unquoted: let the result resolve to its natural type, so
			// `port: ${PORT}` can fill an int and `${DEBUG}` a bool.
			n.Tag = ""
		}
	}
	return nil
}

// Expand expands every ${...} reference and $$ escape in s.
func Expand(s string) (string, error) {
	if !HasReference(s) {
		return s, nil
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '$' || i+1 >= len(s) {
			b.WriteByte(c)
			continue
		}
		switch s[i+1] {
		case '$':
			b.WriteByte('$')
			i++
		case '{':
			end := strings.IndexByte(s[i+2:], '}')
			if end < 0 {
				return "", fmt.Errorf("unterminated ${ in %q (write $$ for a literal $)", s)
			}
			v, err := resolve(s[i+2 : i+2+end])
			if err != nil {
				return "", err
			}
			b.WriteString(v)
			i += 2 + end
		default:
			b.WriteByte(c)
		}
	}
	return b.String(), nil
}

func resolve(ref string) (string, error) {
	if path, ok := strings.CutPrefix(ref, "file:"); ok {
		if path == "" {
			return "", fmt.Errorf("${file:} needs a path")
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("${file:%s}: %w", path, err)
		}
		s := strings.TrimSuffix(string(data), "\n")
		return strings.TrimSuffix(s, "\r"), nil
	}
	name, fallback, hasFallback := strings.Cut(ref, ":-")
	if !validName(name) {
		return "", fmt.Errorf("invalid reference ${%s} (write $$ for a literal $)", ref)
	}
	if v := os.Getenv(name); v != "" {
		return v, nil
	}
	if hasFallback {
		return fallback, nil
	}
	return "", fmt.Errorf("environment variable %s is not set (or empty) and ${%s} has no :-default", name, name)
}

func validName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '_', c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}
