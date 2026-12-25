#!/usr/bin/env bash
# Build both FleetPulse images and side-load them into the Kind node.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${KIND}" "${DOCKER}"
require_cluster

archive=""
trap 'if [[ -n "${archive}" ]]; then rm -f "${archive}"; fi' EXIT

build_and_load() { # repository, build context
  local repository="$1" context="$2" tag
  log "Building ${repository}:dev from ${context}"
  # Single-platform image without attestation manifests: `kind load` cannot
  # import manifest lists whose attestation blobs are missing.
  "${DOCKER}" build --provenance=false --sbom=false -t "${repository}:dev" "${context}"
  tag="$(image_tag "${repository}")"
  "${DOCKER}" tag "${repository}:dev" "${repository}:${tag}"

  log "Loading ${repository}:${tag} into kind cluster '${CLUSTER_NAME}'"
  if ! "${KIND}" load docker-image "${repository}:${tag}" --name "${CLUSTER_NAME}"; then
    warn "kind load docker-image failed; retrying through an image archive"
    archive="$(mktemp -t fleetpulse-image.XXXXXX)"
    "${DOCKER}" save -o "${archive}" "${repository}:${tag}"
    "${KIND}" load image-archive "${archive}" --name "${CLUSTER_NAME}"
    rm -f "${archive}"
  fi
  echo "image tag: ${repository}:${tag}"
}

build_and_load "${IMAGE_REPOSITORY}" "${REPO_ROOT}"
build_and_load "${WEB_IMAGE_REPOSITORY}" "${REPO_ROOT}/frontend"
