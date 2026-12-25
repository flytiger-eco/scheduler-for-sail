#!/usr/bin/env bash
# Package a release candidate and verify the image selected by a default install.
set -euo pipefail

tag=${1:?expected vX.Y.Z}
repository=${2:?expected image repository}
sha=${3:?expected commit SHA}
dest=${4:?expected output directory}
number='(0|[1-9][0-9]*)'
if [[ ! $tag =~ ^v$number\.$number\.$number(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "Expected a release tag such as v1.2.3 or v1.2.3-rc.1" >&2
  exit 1
fi

version=${tag#v}
image_tag="$tag-${sha:0:7}"
if (( ${#image_tag} > 128 )); then
  echo "Release tag is too long for the derived Docker image tag" >&2
  exit 1
fi

chart=deploy/helm/scheduler-for-sail
mkdir -p "$dest"
helm lint --strict "$chart"

# Keep the source chart unchanged when publishing from a fork.
cp -R "$chart" "$dest/"
sed "s|^  repository: .*|  repository: $repository|" "$chart/values.yaml" \
  > "$dest/scheduler-for-sail/values.yaml"
helm package "$dest/scheduler-for-sail" --destination "$dest" \
  --version "$version" --app-version "$image_tag"
helm template scheduler-for-sail "$dest/scheduler-for-sail-$version.tgz" -n kube-system \
  | grep -F "image: \"$repository:$image_tag\""

# Build and publish with the same metadata that passed the render check.
if [[ -n ${GITHUB_ENV:-} ]]; then
  {
    echo "IMAGE=$repository"
    echo "IMAGE_TAG=$image_tag"
    echo "VERSION=$version"
  } >> "$GITHUB_ENV"
fi
