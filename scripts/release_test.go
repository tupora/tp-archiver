// Package scripts tests the release script against a temporary repository, with
// stand-ins for the programs that would publish something.
package scripts

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// repo is a checkout of a small repository with release.sh in it.
type repo struct {
	t    *testing.T
	dir  string // the checkout
	bin  string // comes first in PATH
	log  string // calls of the stand-ins
	head string
}

func newRepo(t *testing.T) *repo {
	t.Helper()
	for _, name := range []string{"bash", "git", "jq", "sha256sum"} {
		if _, err := exec.LookPath(name); err != nil {
			t.Skipf("%s is not installed", name)
		}
	}
	root := t.TempDir()
	r := &repo{t: t, dir: filepath.Join(root, "work"), bin: filepath.Join(root, "bin"), log: filepath.Join(root, "log")}
	script, err := os.ReadFile("release.sh")
	if err != nil {
		t.Fatal(err)
	}
	r.write(filepath.Join(r.dir, "scripts", "release.sh"), string(script))
	r.write(r.log, "")
	r.git("init", "-q", "-b", "main")
	r.git("init", "-q", "--bare", filepath.Join(root, "origin.git"))
	r.git("remote", "add", "origin", filepath.Join(root, "origin.git"))
	r.git("add", ".")
	r.commit()
	r.git("push", "-q", "origin", "main")
	return r
}

func (r *repo) write(path, text string) {
	r.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o755); err != nil {
		r.t.Fatal(err)
	}
}

func (r *repo) git(args ...string) string {
	r.t.Helper()
	args = append([]string{"-c", "user.name=test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false"}, args...)
	cmd := exec.Command("git", args...)
	cmd.Dir = r.dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		r.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (r *repo) commit() {
	r.t.Helper()
	r.git("commit", "-q", "--allow-empty", "-m", "change")
	r.head = r.git("rev-parse", "HEAD")
}

// tag pushes annotated tags, whose own ID is not that of the commit.
func (r *repo) tag(names ...string) {
	r.t.Helper()
	for _, name := range names {
		r.git("tag", "-f", "-m", name, name)
		r.git("push", "-q", "-f", "origin", "refs/tags/"+name)
	}
}

// fake puts a program in PATH that logs its arguments and then runs body.
func (r *repo) fake(name, body string) {
	r.write(filepath.Join(r.bin, name), "#!/usr/bin/env bash\necho \""+name+" $*\" >>'"+r.log+"'\n"+body+"\n")
}

// run returns the output of release.sh, whether it succeeded, and the calls of
// the stand-ins.
func (r *repo) run(args ...string) (out string, ok bool, calls string) {
	r.t.Helper()
	r.write(r.log, "")
	cmd := exec.Command("bash", append([]string{filepath.Join(r.dir, "scripts", "release.sh")}, args...)...)
	cmd.Env = append(os.Environ(), "PATH="+r.bin+string(os.PathListSeparator)+os.Getenv("PATH"), "REGISTRY=registry.example/x", "GITHUB_OUTPUT=")
	text, err := cmd.CombinedOutput()
	log, readErr := os.ReadFile(r.log)
	if readErr != nil {
		r.t.Fatal(readErr)
	}
	return string(text), err == nil, string(log)
}

func TestTagIsVersion(t *testing.T) {
	r := newRepo(t)
	r.tag("v0.1.0", "v1.10.0-rc.1", "v1.0.0-0a.x-y")
	for tag, want := range map[string]string{
		"v0.1.0":        "",
		"v1.10.0-rc.1":  "",
		"v1.0.0-0a.x-y": "",
		"v1":            "is not a version",
		"1.2.3":         "is not a version",
		"v01.2.3":       "is not a version",
		"v1.2.3-":       "is not a version",
		"v1.2.3-01":     "is not a version",
		"v1.2.3+linux":  "is not a version",
		"v1.2.3-$(id)":  "is not a version",
		"v1.2.3\nv1":    "is not a version",
		"v9.9.9":        "cannot fetch",
	} {
		out, ok, _ := r.run("check", tag)
		if ok != (want == "") || !strings.Contains(out, want) {
			t.Errorf("%q: succeeded %v, want an error with %q:\n%s", tag, ok, want, out)
		}
	}
}

func TestTagIsOnMain(t *testing.T) {
	r := newRepo(t)
	r.tag("v0.1.0")
	old := r.head
	r.commit()
	r.tag("v0.2.0")
	if out, ok, _ := r.run("check", "v0.2.0"); ok || !strings.Contains(out, "not on main") {
		t.Errorf("a commit outside main was accepted:\n%s", out)
	}
	r.git("push", "-q", "origin", "main")
	if out, ok, _ := r.run("check", "v0.2.0"); !ok {
		t.Errorf("a commit on main was refused:\n%s", out)
	}
	// Someone moves v0.1.0 while its release runs from the old commit.
	r.tag("v0.1.0")
	r.git("checkout", "-q", old)
	if out, ok, _ := r.run("check", "v0.1.0"); ok || !strings.Contains(out, "does not point to") {
		t.Errorf("a moved tag was accepted:\n%s", out)
	}
}

func TestLatestIsHighestStable(t *testing.T) {
	r := newRepo(t)
	r.fake("docker", "")
	// The releases of these tags failed, so they must not hold back a lower version.
	r.tag("v0.12.0", "v2026.01.02")
	const moves = "--tag registry.example/x/tp-archiver:latest"
	for _, tc := range []struct {
		tag, releases string
		want          bool
	}{
		{"v0.1.0", "", true},
		{"v0.9.0", "v0.10.0 v0.9.0", false},
		{"v0.10.0", "v0.10.0 v0.9.0 vNext v9", true},
		{"v0.11.0", "v0.10.0 v0.9.0", true},
		{"v0.11.0-rc.1", "v0.10.0", false},
	} {
		r.fake("gh", listReleases(tc.releases))
		out, ok, calls := r.run("latest", tc.tag)
		if moved := strings.Contains(calls, moves); !ok || moved != tc.want {
			t.Errorf("%s after %q: succeeded %v, moved latest %v, want %v:\n%s", tc.tag, tc.releases, ok, moved, tc.want, out)
		}
	}
	r.fake("gh", "echo 'HTTP 502' >&2; exit 1")
	if out, ok, calls := r.run("latest", "v0.10.0"); ok || strings.Contains(calls, moves) {
		t.Errorf("latest did not fail without the list of releases:\n%s%s", out, calls)
	}
}

// listReleases is a body for the stand-in of gh. It gives the list of releases to
// the filter in the last argument, as gh does. The list also holds a draft and a
// pre-release with higher versions, which do not count.
func listReleases(tags string) string {
	list := `{"tag_name":"v99.0.0","draft":true,"prerelease":false},{"tag_name":"v98.0.0","draft":false,"prerelease":true}`
	for _, tag := range strings.Fields(tags) {
		list += `,{"tag_name":"` + tag + `","draft":false,"prerelease":false}`
	}
	return `if [ "$1" = api ]; then jq -r "${@: -1}" <<<'[` + list + `]'; exit; fi
`
}

// TestPushOnce checks that a version is pushed only if it is certain that nobody
// has published it.
func TestPushOnce(t *testing.T) {
	r := newRepo(t)
	r.write(filepath.Join(r.dir, "dist", "tp-archiver-0.1.0.tgz"), "")
	for _, tc := range []struct {
		name, answer string // the registry's answer, as docker and helm show it
		status       string
		ok, push     bool
		want         string
	}{
		{"new", "ERROR: registry.example/x: not found", "1", true, true, ""},
		{"same commit", "org.opencontainers.image.revision: " + r.head, "0", true, false, "published already"},
		{"same commit in JSON", `"org.opencontainers.image.revision": "` + r.head + `",`, "0", true, false, "published already"},
		{"other commit", "org.opencontainers.image.revision: " + strings.Repeat("a", 40), "0", false, false, "Release a new version"},
		{"no commit", "name: tp-archiver", "0", false, false, "an unknown commit"},
		{"denied", "ERROR: denied: requested access to the resource is denied", "1", false, false, "cannot check whether"},
		{"no program", "docker: command not found", "127", false, false, "cannot check whether"},
	} {
		body := `case "$*" in *--raw* | show*) echo '` + tc.answer + `' >&2; exit ` + tc.status + ` ;; esac`
		r.fake("docker", body)
		r.fake("helm", body)
		for command, push := range map[string]string{"push-image": "docker buildx build", "push-chart": "helm push"} {
			out, ok, calls := r.run(command, "v0.1.0")
			if ok != tc.ok || strings.Contains(calls, push) != tc.push || !strings.Contains(out, tc.want) {
				t.Errorf("%s, %s: succeeded %v, want %v; pushing should be %v:\n%s%s", command, tc.name, ok, tc.ok, tc.push, out, calls)
			}
		}
	}
}

func TestPackagesArePublic(t *testing.T) {
	r := newRepo(t)
	for _, tc := range []struct {
		docker, helm string
		want         bool
	}{{"exit 0", "exit 0", true}, {"exit 1", "exit 0", false}, {"exit 0", "exit 1", false}} {
		r.fake("docker", tc.docker)
		r.fake("helm", tc.helm)
		if out, ok, _ := r.run("check-public", "v0.1.0"); ok != tc.want {
			t.Errorf("docker: %s, helm: %s: succeeded %v, want %v:\n%s", tc.docker, tc.helm, ok, tc.want, out)
		}
	}
}

// TestPublish checks that a release is made public only after its files are
// uploaded, and that a public one is left alone.
func TestPublish(t *testing.T) {
	const (
		create   = "gh release create --verify-tag --draft "
		upload   = "gh release upload"
		announce = "gh release edit"
	)
	for _, tc := range []struct {
		name, tag, answer string
		ok                bool
		calls             []string // after those that only ask, in this order
	}{
		{"new", "v0.2.0", "echo 'release not found' >&2; exit 1", true,
			[]string{create, upload, upload, announce + " v0.2.0 --draft=false --prerelease=false --latest=true"}},
		{"older version", "v0.1.0", "echo 'release not found' >&2; exit 1", true,
			[]string{create, upload, upload, announce + " v0.1.0 --draft=false --prerelease=false --latest=false"}},
		{"pre-release", "v0.3.0-rc.1", "echo 'release not found' >&2; exit 1", true,
			[]string{create, upload, upload, announce + " v0.3.0-rc.1 --draft=false --prerelease=true --latest=false"}},
		{"draft of a failed run", "v0.2.0", `echo '{"isDraft":true,"assets":[{"name":"checksums.txt"}]}'`, true,
			[]string{upload, upload, announce}},
		{"created by hand", "v0.2.0", `echo '{"isDraft":false,"assets":[]}'`, true, []string{upload, upload, announce}},
		{"complete", "v0.2.0", `echo '{"isDraft":false,"assets":[{"name":"checksums.txt"}]}'`, true, nil},
		{"GitHub is down", "v0.2.0", "echo 'HTTP 502' >&2; exit 1", false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRepo(t)
			r.tag("v0.1.0", "v0.2.0", "v0.3.0-rc.1")
			r.write(filepath.Join(r.dir, "dist", "a.tar.gz"), "a")
			r.write(filepath.Join(r.dir, "dist", "checksums.txt"), "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb  a.tar.gz\n")
			r.fake("gh", listReleases("v0.2.0")+`if [ "$2" = view ]; then `+tc.answer+`; fi`)
			out, ok, log := r.run("publish", tc.tag)
			var calls []string
			for _, call := range strings.Split(strings.TrimSpace(log), "\n") {
				if !strings.HasPrefix(call, "gh api ") && !strings.HasPrefix(call, "gh release view ") {
					calls = append(calls, call)
				}
			}
			if ok != tc.ok || len(calls) != len(tc.calls) {
				t.Fatalf("succeeded %v, want %v and the calls %q:\n%s%s", ok, tc.ok, tc.calls, out, log)
			}
			for i, want := range tc.calls {
				if got := strings.Replace(calls[i], "create "+tc.tag, "create", 1); !strings.HasPrefix(got, want) {
					t.Errorf("call %d is %q, want %q", i+1, calls[i], want)
				}
			}
		})
	}
	t.Run("damaged file", func(t *testing.T) {
		r := newRepo(t)
		r.tag("v0.1.0")
		r.write(filepath.Join(r.dir, "dist", "a.tar.gz"), "b")
		r.write(filepath.Join(r.dir, "dist", "checksums.txt"), "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb  a.tar.gz\n")
		r.fake("gh", "")
		if out, ok, calls := r.run("publish", "v0.1.0"); ok || strings.Contains(calls, "upload") || strings.Contains(calls, "edit") {
			t.Errorf("a file that does not match its checksum was not refused:\n%s%s", out, calls)
		}
	})
}
