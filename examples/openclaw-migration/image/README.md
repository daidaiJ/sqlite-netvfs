# Real OpenClaw image e2e for native <-> SnapshotApply handoff

This image adds the built `sqlite-netvfs` TypeScript driver and the handoff
runner to the real OpenClaw image used by the k3s lab. The runner starts the
real OpenClaw Gateway for native writes, drives SnapshotApply from a separate
Node process while the Gateway is stopped, and verifies the pending-patch
rejection path after an identity-neutral native WAL commit.

## Build

```bash
cd drivers/ts-sqlite && npm run build
cd ../..

ctx=$(mktemp -d)
mkdir -p "$ctx/driver"
cp drivers/ts-sqlite/package.json "$ctx/driver/"
cp -r drivers/ts-sqlite/dist "$ctx/driver/dist"
cp examples/openclaw-migration/tools/openclaw_native_handoff_e2e.mjs "$ctx/runner.mjs"
cp examples/openclaw-migration/image/Dockerfile "$ctx/Dockerfile"

docker build -t sqlite-netvfs-openclaw-lab:e2e-20261226 "$ctx"
```

## Run

Use a host directory on a local filesystem (ext4/XFS) for `/work`; OpenClaw
forces WAL on local filesystems, which is required for the native bypass commit.
`--init` lets the container reap OpenClaw's spawn-broker children so a clean
SIGTERM shutdown exits 0.

```bash
mkdir -p /tmp/nv-oc-e2e-work
docker run --rm --init --entrypoint node \
  -v /tmp/nv-oc-e2e-work:/work \
  sqlite-netvfs-openclaw-lab:e2e-20261226 \
  /opt/nv/runner.mjs \
  --work-dir /work/run \
  --result /work/result.json \
  --image-label sqlite-netvfs-openclaw-lab:e2e-20261226 \
  --base-image higress-registry.cn-hangzhou.cr.aliyuncs.com/agentteams/agentteams-harness-openclaw:v1.2.8@sha256:19253e45689e16a36eaa5ca7d1baf672da96feae02d9c7aa9d700c22bda531a3 \
  --host-label ubuntu-docker-29.6.1 \
  --container-init
```

The runner exits 0 only when all checks pass and prints the result JSON between
`NV_E2E_RESULT_BEGIN` and `NV_E2E_RESULT_END`; it also writes `--result`.
Recorded evidence: `../results/openclaw-real-image-native-handoff-e2e-20261226.json`.
