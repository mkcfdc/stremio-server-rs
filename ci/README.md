# CI workflows

These workflow files are kept here because they could not be committed under `.github/workflows/` with the available token permissions. To enable them, copy them into that directory:

```bash
mkdir -p .github/workflows
cp ci/github-actions-ci.yml .github/workflows/ci.yml
cp ci/github-actions-docker.yml .github/workflows/docker.yml
git add .github/workflows
git commit -m "Enable CI workflows"
git push
```

Pushing files under `.github/workflows/` requires a token with the `workflow` scope (or a GitHub UI upload).

- `github-actions-ci.yml`: `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test`, and a static musl release build.
- `github-actions-docker.yml`: builds the `cpu` and `gpu` images for `linux/amd64` and `linux/arm64`, smoke-tests the amd64 images, and pushes them to GHCR (`ghcr.io/<owner>/<repo>`). The CPU image is tagged `latest`, `mini`, the version, and `sha-<commit>`; the GPU image is tagged `gpu`, `<version>-gpu`, and `sha-<commit>-gpu`. Pull requests build without pushing. New GHCR packages are private by default; change the package visibility in the package settings if you want the images to be public.
