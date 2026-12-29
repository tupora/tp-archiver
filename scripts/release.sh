#!/usr/bin/env bash
# The steps of a release, in the order that .github/workflows/release.yml runs
# them. Needs GNU tar, docker buildx, helm, jq and gh.
#
# Published versions never change. A step that finds its result already published
# from the same commit does nothing, so a failed release can be run again.
set -euo pipefail

usage='usage: scripts/release.sh COMMAND TAG

  check     check that TAG is a version and that its commit is on main
  archives  build dist/*.tar.gz and dist/checksums.txt
  chart     build dist/tp-archiver-VERSION.tgz
  push-image, push-chart
            publish to the registry REGISTRY (default ghcr.io/tupora)
  check-public
            check that anyone can pull the image and the chart
  publish   create the GitHub release from the files in dist
  latest    point the image tag "latest" at TAG if no higher stable version is
            released'

registry=${REGISTRY:-ghcr.io/tupora}
image=$registry/tp-archiver
chart=oci://$registry/charts/tp-archiver
http=() # options for helm
[[ $registry != localhost:* ]] || http=(--plain-http)
platforms='linux/amd64 linux/arm64 darwin/amd64 darwin/arm64'

fail() {
  echo "release: $*" >&2
  exit 1
}

# check_tag accepts vMAJOR.MINOR.PATCH with an optional pre-release suffix.
# Image tags cannot hold the "+" of semver's build metadata.
check_tag() {
  local number='(0|[1-9][0-9]*)' id='(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)'
  [[ $1 =~ ^v$number\.$number\.$number(-$id(\.$id)*)?$ ]] ||
    fail "tag \"$1\" is not a version such as v1.2.3 or v1.2.3-rc.1. Delete it and push a correct one."
}

stable() { [[ $tag != *-* ]]; }

# is_latest succeeds if TAG is stable and no higher stable version is released. An
# older release may be run again after a newer one. Pushed tags do not count: the
# release of a higher tag may have failed, and then "latest" would not move.
is_latest() {
  local released
  released=$(gh api --paginate 'repos/{owner}/{repo}/releases?per_page=100' \
    --jq '.[] | select((.draft or .prerelease) | not) | .tag_name') ||
    fail "cannot list the releases, which show whether $tag is the latest. Run the failed job again."
  [[ $(grep -xE 'v[0-9]+\.[0-9]+\.[0-9]+' <<<"$tag"$'\n'"$released" | sort -V | tail -n 1) == "$tag" ]]
}

check() {
  git fetch --quiet origin '+refs/heads/main:refs/remotes/origin/main' "+refs/tags/$tag:refs/tags/$tag" ||
    fail "cannot fetch main and tag $tag from origin"
  [[ $(git rev-parse "refs/tags/$tag^{commit}") == "$commit" ]] ||
    fail "tag $tag does not point to $commit, which is checked out. If the tag was moved, release a new version instead."
  git merge-base --is-ancestor "$commit" refs/remotes/origin/main ||
    fail "tag $tag points to $commit, which is not on main. Delete the tag, merge the commit and tag main."
  echo "$tag is at $commit, which is on main"
}

archives() {
  local platform name dir time
  time=$(git log -1 --format=%ct)
  rm -rf dist/archives dist/*.tar.gz dist/checksums.txt
  for platform in $platforms; do
    name=tp-archiver_${version}_${platform/\//_}
    dir=dist/archives/$name
    docker buildx build --platform "$platform" --target archive --build-arg "VERSION=$tag" \
      --provenance=false --output "type=local,dest=$dir" .
    # Fixed owners, modes, order and times: the same content gives the same checksum.
    tar -C dist/archives --sort=name --owner=0 --group=0 --numeric-owner --mode=u+w,a+rX --mtime="@$time" \
      -cf - "$name" | gzip -n >"dist/$name.tar.gz"
  done
  (cd dist && sha256sum -- *.tar.gz >checksums.txt)

  # The machine can only run its own binary. All four are built the same way.
  local arch=amd64 got
  [[ $(uname -m) == x86_64 ]] || arch=arm64
  got=$("dist/archives/tp-archiver_${version}_linux_$arch/tp-archiver" version)
  [[ $got == "$tag" ]] || fail "the binary reports version \"$got\", not $tag"
  rm -rf dist/archives
}

chart() {
  local stage
  stage=$(mktemp -d)
  cp -R charts/tp-archiver LICENSE.md "$stage"
  mv "$stage/LICENSE.md" "$stage/tp-archiver/"
  # push-chart reads this back to tell a second run from a moved tag.
  printf '\nannotations:\n  org.opencontainers.image.revision: %s\n' "$commit" >>"$stage/tp-archiver/Chart.yaml"
  mkdir -p dist
  helm lint --strict "$stage/tp-archiver"
  # The chart runs the image tagged with its appVersion.
  helm package "$stage/tp-archiver" --version "$version" --app-version "$version" --destination dist
  rm -rf "$stage"
  helm template test "dist/tp-archiver-$version.tgz" | grep -F "image: \"ghcr.io/tupora/tp-archiver:$version\"" ||
    fail "the chart does not use image tag $version"
}

# published prints the commit that a version was published from, using the given
# command, or nothing if there is no such version. Any other failure, such as a
# refused login, stops the release: it does not show that the version is free.
published() {
  local what=$1 out
  shift
  if ! out=$("$@" 2>&1); then
    grep -qiE ': not found$|manifest unknown|name unknown' <<<"$out" ||
      fail "cannot check whether $what is published already: $out"
    return
  fi
  out=$(sed -nE 's/.*org\.opencontainers\.image\.revision"?: *"?([0-9a-f]{40}).*/\1/p' <<<"$out" | head -n 1)
  echo "${out:-an unknown commit}"
}

# exists succeeds if the version is published from this commit, and stops the
# release if it is published from another one.
exists() {
  local from
  from=$(published "$@") || exit 1
  [[ -n $from ]] || return 1
  [[ $from == "$commit" ]] ||
    fail "$1 is published already, from $from and not from $commit. Release a new version instead of moving the tag."
  echo "$1 is published already"
}

push_image() {
  local ref=$image:$version digest
  if ! exists "$ref" docker buildx imagetools inspect --raw "$ref"; then
    docker buildx build --platform linux/amd64,linux/arm64 --build-arg "VERSION=$tag" \
      --annotation "index,manifest:org.opencontainers.image.source=https://github.com/tupora/tp-archiver" \
      --annotation "index,manifest:org.opencontainers.image.revision=$commit" \
      --annotation "index,manifest:org.opencontainers.image.version=$version" \
      --annotation "index,manifest:org.opencontainers.image.description=Moves old database rows to cheaper storage" \
      --provenance=mode=max --sbom=true --tag "$ref" --push .
  fi
  digest=$(docker buildx imagetools inspect --format '{{.Manifest.Digest}}' "$ref")
  echo "$ref is $digest"
  echo "digest=$digest" >>"${GITHUB_OUTPUT:-/dev/null}"
}

push_chart() {
  exists "$chart:$version" helm show chart "$chart" --version "$version" "${http[@]}" ||
    helm push "dist/tp-archiver-$version.tgz" "${chart%/*}" "${http[@]}"
}

# check_public must run without a login. GitHub makes new packages private, so
# the first release stops here until someone changes that.
check_public() {
  if ! docker buildx imagetools inspect "$image:$version" >/dev/null ||
    ! helm show chart "$chart" --version "$version" "${http[@]}" >/dev/null; then
    fail "$image or $chart cannot be pulled without a login. After the first release, make both packages public as CONTRIBUTING.md describes and run the failed jobs again."
  fi
}

# publish fills a draft and announces it last, so that nobody sees a release
# without its files. A draft may be left over from a failed run.
publish() {
  local out prerelease=true latest=false
  if stable; then prerelease=false; fi
  if is_latest; then latest=true; fi
  (cd dist && sha256sum --check --strict checksums.txt)

  if ! out=$(gh release view "$tag" --json isDraft,assets 2>&1); then
    [[ $out == *"release not found"* ]] || fail "cannot check whether release $tag exists: $out"
    gh release create "$tag" --verify-tag --draft --title "$tag" --generate-notes
    out='{"isDraft":true,"assets":[]}'
  fi
  # The checksums are uploaded last, so a release that has them is complete.
  if jq -e '(.isDraft | not) and any(.assets[]; .name == "checksums.txt")' <<<"$out" >/dev/null; then
    echo "release $tag is published already"
    return
  fi
  gh release upload "$tag" --clobber dist/*.tar.gz
  gh release upload "$tag" --clobber dist/checksums.txt
  gh release edit "$tag" --draft=false --prerelease=$prerelease --latest=$latest
}

latest() {
  if ! is_latest; then
    echo "$tag is a pre-release or a higher version is released: \"latest\" stays as it is"
    return
  fi
  docker buildx imagetools create --tag "$image:latest" "$image:$version"
}

[[ $# -eq 2 ]] || { echo "$usage" >&2; exit 2; }
cd "$(dirname "$0")/.."
tag=$2
check_tag "$tag"
version=${tag#v}
commit=$(git rev-parse HEAD)
case $1 in
check | archives | chart | publish | latest) "$1" ;;
push-image) push_image ;;
push-chart) push_chart ;;
check-public) check_public ;;
*) echo "$usage" >&2; exit 2 ;;
esac
