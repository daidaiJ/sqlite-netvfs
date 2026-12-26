# Real OpenClaw image for the native <-> SnapshotApply handoff e2e.
# Build context must contain:
#   driver/package.json, driver/dist/**  (built sqlite-netvfs TS driver)
#   runner.mjs                           (copy of tools/openclaw_native_handoff_e2e.mjs)
ARG OPENCLAW_BASE=higress-registry.cn-hangzhou.cr.aliyuncs.com/agentteams/agentteams-harness-openclaw:v1.2.8
FROM ${OPENCLAW_BASE}

COPY driver /opt/nv/driver
COPY runner.mjs /opt/nv/runner.mjs

LABEL org.sqlite-netvfs.validation="openclaw-native-handoff-e2e"
