package main

import (
	"bytes"
	"strings"
	"testing"
)

func parseKeygenOutput(t *testing.T, output string) (string, string) {
	t.Helper()

	lines := strings.Split(strings.TrimSpace(output), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 output lines, got %d: %q", len(lines), output)
	}

	var privateKey, publicKey string
	for _, line := range lines {
		key, value, ok := strings.Cut(line, ": ")
		if !ok {
			t.Fatalf("invalid output line %q", line)
		}
		switch key {
		case "privatekey":
			privateKey = value
		case "publickey":
			publicKey = value
		default:
			t.Fatalf("unexpected output key %q", key)
		}
	}
	if privateKey == "" || publicKey == "" {
		t.Fatalf("missing key in output: %q", output)
	}
	return privateKey, publicKey
}

func TestRunKeygen(t *testing.T) {
	var output, stderr bytes.Buffer
	if code := run([]string{"keygen"}, &output, &stderr); code != 0 {
		t.Fatalf("run keygen returned %d, stderr: %s", code, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}

	privateKey, publicKey := parseKeygenOutput(t, output.String())
	if privateKey == "" || publicKey == "" {
		t.Fatal("missing generated key")
	}
}

func TestRunKeygenRejectsArguments(t *testing.T) {
	var output, stderr bytes.Buffer
	if code := run([]string{"keygen", "extra"}, &output, &stderr); code != 2 {
		t.Fatalf("expected exit code 2, got %d", code)
	}
	if output.Len() != 0 {
		t.Fatalf("unexpected stdout: %q", output.String())
	}
	if !strings.Contains(stderr.String(), "usage: truenas-csi keygen") {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}
}

func TestRunHelp(t *testing.T) {
	var output, stderr bytes.Buffer
	if code := run([]string{"help"}, &output, &stderr); code != 0 {
		t.Fatalf("run help returned %d", code)
	}
	if !strings.Contains(output.String(), "truenas-csi keygen") {
		t.Fatalf("unexpected help output: %q", output.String())
	}
}
