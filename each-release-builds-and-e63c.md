---
status: started
with: ahmetasik
group: 1-easy-install-26c7
groupTitle: 1. Easy install on Kubernetes
---
# Publish server image and chart on version tags

> Each release builds and pushes a versioned server image and Helm chart to a public registry, so `helm install` needs no image build.

Today you must build and push the server image yourself before you can install Rations on Kubernetes. After this change, pushing a version tag such as v0.1.0 starts a GitHub workflow. It publishes the image as ghcr.io/zinde-ai/rations-server and the chart as ghcr.io/zinde-ai/charts/rations, both with that version. The chart then uses the published image by itself, so one `helm install` command is enough.

The workflow does nothing else, and the normal checks stay local. It stops before publishing anything if the tag does not match the version in the code, or if that version was already published. A new local command, `make release-test`, tries the whole path with a throwaway registry and a throwaway cluster.

Nothing is public until you push the first tag after the merge. You may then have to set both packages to public once by hand.

## Done when

- [ ] With default values, every container that the chart renders from the server image uses `ghcr.io/zinde-ai/rations-server:<appVersion>`. This includes the controller and the uninstall Job with `autoGrow.enabled=true`. `image.repository` and `image.tag` still replace it. Proved by `make helm-test` (`deploy/helm/check_render.py`), and by `crates/rations-server/tests/ops_docs.rs` for the settings table in `docs/OPERATIONS.md`.
- [ ] `deploy/release.sh check <tag>` exits with 0 only if the tag is `v` plus the workspace version in `Cargo.toml`, and that version equals both `version` and `appVersion` in `Chart.yaml`. For a missing tag, a malformed tag or any mismatch it exits with another code and names on stderr the values that differ. It decides this before it contacts a registry. Proved by a new test file, `crates/rations-server/tests/release.rs`, which also checks that the versions in the repository agree.
- [ ] If the chart of that version is already in the registry, `check`, `image` and `publish` of `deploy/release.sh` each stop with an error that names the version, and the published image and chart stay unchanged. If an earlier run stopped before the chart was pushed, running the release again completes it. Proved by `make release-test` against a local registry.
- [ ] `.github/workflows/release.yml` starts only on a pushed tag that begins with `v`. Its token can only read the contents and write packages, it uses no other secret, and every action it uses is pinned to a full commit id. It calls `deploy/release.sh` for the check, for one image each on amd64 and arm64, and for the publishing, in this order, and a failed step stops the later ones. Proved by `crates/rations-server/tests/release.rs`, which reads the file.
- [ ] `make release-test` publishes to a throwaway local registry and then runs `helm install` with the chart from that registry on a new kind cluster. No image is loaded into the cluster by hand. All pods become ready, and a stored record can be read back. It exits with 0 only if all of this holds, and removes its cluster and registry also after a failure. With `CHART` and `VERSION` set it builds and publishes nothing, and installs that published chart with its default image instead. Proved by running `make release-test`.
- [ ] The install commands in `README.md` and `docs/OPERATIONS.md` use `oci://ghcr.io/zinde-ai/charts/rations` with a `--version` equal to the chart's version, and need no `docker build` and no `image.*` setting. Proved by `crates/rations-server/tests/release.rs`.

## Not included

- Pushing the first version tag, and setting the two packages to public. The owner does both after the merge.
- Running `make lint`, `make test` or any other check on GitHub.
- A `make release` command for publishing from your own machine.
- Raising the version number, a changelog, GitHub release pages, and a `latest` tag.
- Signatures, a list of the image's contents (SBOM), and security scans of the image.
- Publishing the playground image, the Rust crates, the Go modules or plain binaries.
- Changes to the server, the controller, or any chart default other than the image address.

## Assumed

- Decision: the steps live in a script, `deploy/release.sh`, and the workflow only calls it. Reason: the same steps can then be tried locally against a throwaway registry. It is not offered as a second way to release.
- Decision: the script has three commands. `check <tag>` compares the versions and looks for an earlier release. `image <tag>` builds the image for the processor of the machine, runs `deploy/docker-smoke.sh` on it and pushes it as `<version>-amd64` or `<version>-arm64`. `publish <tag> <arch>...` joins these images under `<version>` and pushes the chart last. `REGISTRY` replaces the default `ghcr.io/zinde-ai`. Reason: tests and the workflow need fixed names.
- Decision: the image is published for amd64 and arm64, each built on a GitHub machine of its own kind. Reason: kind on an Apple computer needs arm64, and building it by emulation is very slow.
- Decision: the image, the chart and the code share one version number, and the tag adds a `v`. The published versions have no `v`. Reason: the chart already takes the image tag from its own `appVersion`.
- Decision: a published version is never replaced, and the chart marks a release as complete because it is pushed last. Reason: an install of a version must always give the same thing, while a release that broke off can still be finished.
- Decision: if the registry gives an unclear answer to whether a version exists, such as a network error, the release stops. The builder looks up how GitHub's registry answers for a package that does not exist yet, so that the first release is not refused.
- Decision: the image carries the standard source label with the repository's address, and the chart names the same address as its source. Reason: GitHub then links both packages to this repository.
- Decision: the workflow logs in with the token that GitHub gives each run, passed through standard input. The tag name reaches the script as an environment variable and is never pasted into a shell command. Reason: no stored key is needed, and a strange tag name cannot run commands.
- Decision: `make release-test` uses its own names for the kind cluster and the registry and its own kubeconfig file, like `deploy/helm/drain.sh`. It runs helm through docker if helm is not installed. It tests the processor type of the machine it runs on.
- Anyone who loaded a local image named `rations-server:0.1.0` and relied on the chart's old default must now set `image.repository`. The project's own scripts already set it.
- `docs/OPERATIONS.md` also gets short steps for making a release, including the one-time change to public and the check of the real release with `CHART` and `VERSION`. It keeps a short note on using an image of your own. `docs/SPEC.md` gets the rules, and `docs/DECISIONS.md` the choices, with the owner's two answers of 2027-01-01 marked as the owner's.
- `SECURITY.md` says that there are no released versions yet, and `CLAUDE.md` says that there is no GitHub CI. Both sentences are corrected to fit: the latest release is covered as well, and GitHub only publishes releases and runs no checks. `CLAUDE.md` and `Makefile` may only be merged by the owner.
- `make test` does not run the chart and cluster scripts, so the builder also runs `make helm-test` and `make release-test` and reports the results. The real workflow can only be seen working after the first tag is pushed.

## Decisions

- What should start the publishing of a release? The project has no GitHub CI today (CLAUDE.md says so), so the first option adds its first GitHub workflow. That workflow may only read the code and write packages. **A GitHub workflow publishes the image and the chart when you push a version tag such as v0.1.0. It does nothing else, and the normal checks stay local.**
- Under which public address should the image and the chart appear? Users will write this address into their installs, so it is hard to change later, and anyone can download what is published there. **GitHub's registry, under the owner of this repository: ghcr.io/zinde-ai/rations-server for the image and ghcr.io/zinde-ai/charts/rations for the chart. You may have to set both to public once by hand, after the first release.**
