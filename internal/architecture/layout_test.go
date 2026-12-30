package architecture

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// shared lists the top-level directories every service may import. Any other
// top-level directory is a service (or a tool), whether or not it is listed
// anywhere, so a new one is covered by the rule from its first package.
var shared = []string{"internal", "message-queue"}

type pkg struct {
	ImportPath string
	Name       string
}

// exposed returns the packages that code outside their service could import:
// packages that are neither shared code, nor a command (package main can't be
// imported), nor under an internal directory of their service.
//
// Go only lets code under x/ import x/internal/..., so keeping every other
// package of a service under its internal directory makes the compiler enforce
// the service boundaries: services can't import each other, and shared code
// can't import a service. This test only has to check that nothing is left
// outside.
func exposed(module string, pkgs []pkg) []string {
	var out []string
	for _, p := range pkgs {
		rel, ok := strings.CutPrefix(p.ImportPath, module+"/")
		if !ok || p.Name == "main" {
			continue
		}
		parts := strings.Split(rel, "/")
		if slices.Contains(shared, parts[0]) || slices.Contains(parts[1:], "internal") {
			continue
		}
		out = append(out, p.ImportPath)
	}
	return out
}

func TestExposed(t *testing.T) {
	const module = "example.com/app"
	pkgs := []pkg{
		{module + "/billing/internal/api", "api"},
		{module + "/billing/internal/store/pg", "pg"},
		{module + "/billing/cmd/billing", "main"},
		{module + "/billing/api", "api"},           // exposed
		{module + "/shipping/worker", "worker"},    // exposed: new service, listed nowhere
		{module + "/shipping/api/internal/x", "x"}, // under an internal directory deeper down
		{module + "/internal/events", "events"},
		{module + "/message-queue/rabbit", "rabbit"},
		{module + "/tools/seed", "main"},
		{"example.com/other/lib", "lib"}, // outside the module
	}
	got := exposed(module, pkgs)
	want := []string{module + "/billing/api", module + "/shipping/worker"}
	if !slices.Equal(got, want) {
		t.Fatalf("exposed = %q, want %q", got, want)
	}
}

func TestServicePackagesAreInternal(t *testing.T) {
	module, pkgs := goList(t)
	for _, p := range exposed(module, pkgs) {
		t.Errorf("%s can be imported by other services and by shared code\n"+
			"\tmove it under its service's internal/ directory, so the compiler keeps the services apart;\n"+
			"\tif every service needs it, move it to shared code (%s)",
			p, strings.Join(shared, "/, ")+"/")
	}
}

// goList returns the module path and the module's packages.
func goList(t *testing.T) (string, []pkg) {
	t.Helper()
	module := strings.TrimSpace(run(t, "go", "list", "-m"))
	dir := strings.TrimSpace(run(t, "go", "list", "-m", "-f", "{{.Dir}}"))
	out := run(t, "go", "list", "-json", dir+"/...")

	var pkgs []pkg
	dec := json.NewDecoder(bytes.NewReader([]byte(out)))
	for {
		var p pkg
		err := dec.Decode(&p)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode go list output: %v", err)
		}
		pkgs = append(pkgs, p)
	}
	if len(pkgs) == 0 {
		t.Fatal("go list found no packages")
	}
	return module, pkgs
}

func run(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.Command(name, args...).Output()
	if err != nil {
		t.Fatalf("%s %s: %v%s", name, strings.Join(args, " "), err, stderr(err))
	}
	return string(out)
}

func stderr(err error) string {
	if e, ok := errors.AsType[*exec.ExitError](err); ok && len(e.Stderr) > 0 {
		return fmt.Sprintf("\n%s", e.Stderr)
	}
	return ""
}
