# Contributing

## Terms

By opening a pull request you confirm that:

- The contribution is your own work, or you have the right to submit it.
- It is not copied, translated or adapted from Percona Toolkit or any other code under
  the GPL, AGPL or a similar license. That includes documentation and help text.
- Tupora may distribute it under this project's [license](LICENSE.md) and under other
  license terms.

If you have read the source of a similar GPL tool, describe the behaviour you want in an
issue and let someone else implement it.

## Dependencies

CI rejects dependencies under GPL, AGPL and similar licenses. MIT, BSD, Apache 2.0 and
MPL 2.0 are fine.

## Before you open a pull request

```bash
gofmt -l .
go vet ./...
go test -race ./...
```

Changes to `internal/core/runner.go` need a test showing that rows survive a failure at
the step you changed.

## Releasing

1. Check that CI passes on `main`, and that the versions in the README and `examples/` are
   the ones you want users to copy.
2. Tag a commit on `main` and push the tag:

   ```bash
   git tag -a v0.1.0 -m v0.1.0 <commit>
   git push origin v0.1.0
   ```

   A version with a suffix, such as `v0.2.0-rc.1`, becomes a pre-release and does not move
   the image tag `latest`.
3. Watch the [Release workflow](.github/workflows/release.yml). It tests the commit, then
   publishes the image, the chart and the GitHub release, in that order. Do not create the
   release yourself: that would announce it before its files exist.
4. Edit the generated release notes if they need it.

**If a job fails**, use "Re-run failed jobs". Versions that are already published are left as
they are. If the commit itself has to change, release a new version: the workflow refuses to
publish a version again from another commit. Push one tag at a time, because GitHub keeps only
one release waiting and cancels the others.

**The first release needs help once**, because GitHub makes new packages private. The workflow
stops in the `release` job, before anything is announced. Then:

1. An organization owner allows public packages: organization Settings, Packages, Package
   creation, Public.
2. In the settings of both [packages](https://github.com/orgs/tupora/packages),
   `tp-archiver` and `charts/tp-archiver`, change the visibility to public. This cannot be
   undone.
3. Re-run the failed jobs.

To try the packaging without publishing, start a registry and point `REGISTRY` at it, as the
`package` job in [ci.yml](.github/workflows/ci.yml) does.
