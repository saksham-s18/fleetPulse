#!/usr/bin/env bash
# Build the FleetPulse image and side-load it into the Kind node.
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
require_tools "${KIND}" "${DOCKER}"
require_cluster

log "Building ${IMAGE_REPOSITORY}:dev from ${REPO_ROOT}"
# Single-platform image without attestation manifests: `kind load` cannot
# import manifest lists whose attestation blobs are missing.
"${DOCKER}" build --provenance=false --sbom=false -t "${IMAGE_REPOSITORY}:dev" "${REPO_ROOT}"

TAG="$(image_tag)"
"${DOCKER}" tag "${IMAGE_REPOSITORY}:dev" "${IMAGE_REPOSITORY}:${TAG}"

log "Loading ${IMAGE_REPOSITORY}:${TAG} into kind cluster '${CLUSTER_NAME}'"
if ! "${KIND}" load docker-image "${IMAGE_REPOSITORY}:${TAG}" --name "${CLUSTER_NAME}"; then
  warn "kind load docker-image failed; retrying through an image archive"
  archive="$(mktemp -t fleetpulse-image.XXXXXX)"
  trap 'rm -f "${archive}"' EXIT
  "${DOCKER}" save -o "${archive}" "${IMAGE_REPOSITORY}:${TAG}"
  "${KIND}" load image-archive "${archive}" --name "${CLUSTER_NAME}"
fi
echo "image tag: ${TAG}"
