# Builds the deployable images for the Azure demo host.
# GitHub Actions runs `docker buildx bake -f docker-bake.hcl --push` with TAG set to the commit SHA,
# and the VM pulls them, so the small VM never compiles code.
#   Local check: docker buildx bake -f docker-bake.hcl --print
# Pass -f explicitly: without it, bake also loads compose.yaml, which needs host secrets.
# Every image is a tag in one public package: <REPO>:<service>-<TAG>.

variable "REPO" {
  default = "ghcr.io/abhaybhan/project-meteor"
}

variable "TAG" {
  default = "dev"
}

group "default" {
  targets = ["api", "worker", "delivery", "aggregation", "kafka", "web"]
}

target "_common" {
  context   = "."
  platforms = ["linux/amd64"]
  labels = {
    "org.opencontainers.image.source" = "https://github.com/AbhayBhan/project-meteor"
  }
}

target "_engine" {
  inherits   = ["_common"]
  dockerfile = "deploy/engine.Dockerfile"
}

target "api" {
  inherits = ["_engine"]
  target   = "api"
  tags     = ["${REPO}:api-${TAG}"]
}

target "worker" {
  inherits = ["_engine"]
  target   = "worker"
  tags     = ["${REPO}:worker-${TAG}"]
}

target "delivery" {
  inherits = ["_engine"]
  target   = "delivery"
  tags     = ["${REPO}:delivery-${TAG}"]
}

target "aggregation" {
  inherits = ["_engine"]
  target   = "aggregation"
  tags     = ["${REPO}:aggregation-${TAG}"]
}

target "kafka" {
  inherits = ["_engine"]
  target   = "kafka"
  tags     = ["${REPO}:kafka-${TAG}"]
}

target "web" {
  inherits   = ["_common"]
  dockerfile = "deploy/web.Dockerfile"
  tags       = ["${REPO}:web-${TAG}"]
}
