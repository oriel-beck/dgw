package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/oriel-beck/dgw/internal/testutil"
)

var rabbit *testutil.Rabbit

func TestMain(m *testing.M) { testutil.RunWithRabbit(m, &rabbit) }

func TestConformanceTypeScript(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("needs Node.js")
	}
	adapter, err := filepath.Abs("../../clients/typescript/test/conformance.ts")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(adapter), "../node_modules/amqplib")); err != nil {
		t.Skip("run npm ci in clients/typescript first")
	}

	var out, errOut bytes.Buffer
	err = runSuite(context.Background(), config{
		amqpURL:   rabbit.URL,
		adminURL:  rabbit.AdminURL,
		clientCmd: []string{"node", adapter},
		stdout:    &out,
		stderr:    &errOut,
	})
	t.Log("\n" + out.String())
	if err != nil {
		t.Fatalf("conformance suite failed: %v\nstderr:\n%s", err, errOut.String())
	}
}

func TestConformanceGo(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	bin := filepath.Join(t.TempDir(), "dgw-go-conformance")
	build := exec.Command("go", "build", "-race", "-o", bin, "../../clients/go/cmd/conformance")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build go conformance adapter: %v\n%s", err, out)
	}

	var out, errOut bytes.Buffer
	err := runSuite(context.Background(), config{
		amqpURL:   rabbit.URL,
		adminURL:  rabbit.AdminURL,
		clientCmd: []string{bin},
		stdout:    &out,
		stderr:    &errOut,
	})
	t.Log("\n" + out.String())
	if err != nil {
		t.Fatalf("go conformance suite failed: %v\nstderr:\n%s", err, errOut.String())
	}
}

func TestConformancePython(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	py, err := filepath.Abs("../../clients/python/.venv/bin/python")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(py); err != nil {
		t.Skip("create clients/python/.venv with aio-pika and aiohttp first")
	}
	adapter, err := filepath.Abs("../../clients/python/tests/conformance.py")
	if err != nil {
		t.Fatal(err)
	}

	var out, errOut bytes.Buffer
	err = runSuite(context.Background(), config{
		amqpURL:   rabbit.URL,
		adminURL:  rabbit.AdminURL,
		clientCmd: []string{py, adapter},
		stdout:    &out,
		stderr:    &errOut,
	})
	t.Log("\n" + out.String())
	if err != nil {
		t.Fatalf("python conformance suite failed: %v\nstderr:\n%s", err, errOut.String())
	}
}

func TestConformanceRust(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	cargo, err := exec.LookPath("cargo")
	if err != nil {
		t.Skip("needs cargo (Rust toolchain)")
	}
	rustDir, err := filepath.Abs("../../clients/rust")
	if err != nil {
		t.Fatal(err)
	}
	targetDir := t.TempDir()
	build := exec.Command(cargo, "build", "--example", "conformance", "--target-dir", targetDir)
	build.Dir = rustDir
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build rust conformance adapter: %v\n%s", err, out)
	}
	bin := filepath.Join(targetDir, "debug", "examples", "conformance")

	var out, errOut bytes.Buffer
	err = runSuite(context.Background(), config{
		amqpURL:   rabbit.URL,
		adminURL:  rabbit.AdminURL,
		clientCmd: []string{bin},
		stdout:    &out,
		stderr:    &errOut,
	})
	t.Log("\n" + out.String())
	if err != nil {
		t.Fatalf("rust conformance suite failed: %v\nstderr:\n%s", err, errOut.String())
	}
}
