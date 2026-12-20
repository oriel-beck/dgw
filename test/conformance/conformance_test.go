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
	adapter, err := filepath.Abs("typescript/conformance.mts")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat("../../core/typescript/node_modules/amqplib"); err != nil {
		t.Skip("run npm ci in core/typescript first")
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
	build := exec.Command("go", "build", "-race", "-o", bin, ".")
	build.Dir = "go"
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
	py, err := filepath.Abs("../../core/python/.venv/bin/python")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(py); err != nil {
		t.Skip("create core/python/.venv with aio-pika and aiohttp first")
	}
	adapter, err := filepath.Abs("python/conformance.py")
	if err != nil {
		t.Fatal(err)
	}
	core, err := filepath.Abs("../../core/python")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("PYTHONPATH", core)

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
	targetDir := t.TempDir()
	build := exec.Command(cargo, "build", "--target-dir", targetDir)
	build.Dir = "rust"
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build rust conformance adapter: %v\n%s", err, out)
	}
	bin := filepath.Join(targetDir, "debug", "dgw-conformance-rust")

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
