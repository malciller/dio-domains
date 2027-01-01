# ────────────────────────────────────────────────────────────────────────────────
# Dio – Dockerfile (application image)
#
# Builds the engine on top of a prebuilt OxCaml base image (Dockerfile.base)
# that already contains the OxCaml compiler and every opam dependency. Only the
# engine sources are compiled here, so ordinary code changes build in well under
# a minute; the compiler is never rebuilt.
#
# The base image must exist first:
#   docker build -f Dockerfile.base -t dio-oxcaml-base:5.2.0minus40 .
#
# Then:
#   docker build -t dio .
#
# Stage 1: build  – the base image, plus a native build of the engine
# Stage 2: runtime – minimal Ubuntu with only shared libs + binaries
# ────────────────────────────────────────────────────────────────────────────────

ARG DIO_BASE_IMAGE=dio-oxcaml-base:5.2.0minus40

# ==============================================================================
# STAGE 1 — Build (base image already has the toolchain and dependencies)
# ==============================================================================
FROM ${DIO_BASE_IMAGE} AS builder

USER opam
WORKDIR /app

# 1. Copy the source tree
COPY --chown=opam:opam . .

# 2. Build native executables in parallel with Dune cache. [dio_persist] is the
#    out-of-process state writer: keeping it in the same image means the entrypoint
#    can run it as a sidecar of the engine container (same /app/data mount, same
#    /tmp for the socket) with no extra service or volume.
#
#    Dune's shared cache is OFF by default, which made the cache mount below a no-op:
#    every deploy threw away this layer's _build tree and recompiled the whole in-tree
#    library set under flambda -O3 from scratch. Enable it so a cold _build can be
#    refilled from the cache, and keep _build itself in a second cache mount so the
#    common case (one changed module) is a true incremental dune build rather than a
#    full artifact restore. [direct] writes through to the mount instead of spawning
#    the cache daemon, which needs a runtime dir this stage lacks.
ENV DUNE_CACHE=enabled
ENV DUNE_CACHE_TRANSPORT=direct

# Cap the compiler's parallelism by memory, not core count. flambda2 -O3 holds a large
# working set per [ocamlopt]; on the deploy host 16 jobs on 8 GB of free RAM swap and
# the build takes minutes instead of seconds. Override with
#   docker build --build-arg DIO_BUILD_JOBS=<n> ...
ARG DIO_BUILD_JOBS=8

# The cache mounts are only visible inside this RUN, so stage the executables somewhere
# the runtime stage can COPY from.
RUN --mount=type=cache,target=/home/opam/.cache/dune,uid=1000,gid=1000 \
    --mount=type=cache,target=/app/_build,uid=1000,gid=1000 \
    eval $(opam env) \
    && dune build -j "$DIO_BUILD_JOBS" --profile=release \
         bin/main.exe bin/dashboard.exe bin/dio_persist.exe \
         bin/lane.exe bin/executor.exe \
    && mkdir -p /app/out \
    && cp _build/default/bin/main.exe \
          _build/default/bin/dashboard.exe \
          _build/default/bin/dio_persist.exe \
          _build/default/bin/lane.exe \
          _build/default/bin/executor.exe \
          /app/out/

# 2a. Record the exact installed opam package set (name, version, license) so the
#     released image carries a manifest of every OCaml library it links. Copied
#     into the runtime stage below.
RUN eval $(opam env) \
    && opam list --installed --columns=name,version,license: 2>/dev/null \
       | sort -f > /app/opam-packages.txt

# ==============================================================================
# STAGE 1b — Optional Lighter signer
# ==============================================================================
# The precompiled Go signer (lighter-go) statically bundles go-ethereum,
# gnark-crypto and a Go stdlib; those modules dominate image CVE scans and are
# reported against the published image even though the library is only loaded
# when a Lighter symbol is configured (dlopen via lighter_ffi, lazily). It is
# therefore
# EXCLUDED from the default image. Re-include it for a Lighter deployment with:
#   docker build --build-arg INCLUDE_LIGHTER_SIGNER=1 ...
FROM builder AS lighter_signer
ARG INCLUDE_LIGHTER_SIGNER=0
RUN mkdir -p /app/signer-out \
    && if [ "$INCLUDE_LIGHTER_SIGNER" = "1" ]; then \
         cp /app/native/lighter-signer-linux-amd64.so /app/signer-out/; \
       fi

# ==============================================================================
# STAGE 2 — Runtime (minimal)
# ==============================================================================
# Pinned ubuntu:24.04. Moving off 22.04 is what clears the CVEs carried by its
# old base packages (glibc 2.35, perl 5.34, tar 1.34, pcre2 10.39, zstd 1.4.8,
# ncurses 6.3, systemd 249, shadow 4.8, gcc-12). 24.04 ships the patched versions
# and keeps a shell + coreutils, which the documented `--entrypoint cp` config
# extraction relies on (a distroless base would drop those).
FROM ubuntu:24.04@sha256:224a1869083a311ef3f13648a154ba79832fbef6364d31493642ca03082da254 AS runtime

# 3. Runtime shared libraries only. Kept to what the engine actually links:
#    `ldd /usr/local/bin/dio` -> jemalloc, secp256k1, ssl/crypto, stdc++,
#    gcc_s, m, c. gmp/pcre/pq/zlib are NOT linked and are deliberately omitted
#    here; libpq5 in particular drags in krb5/ldap/gnutls. libssl is named
#    libssl3t64 on 24.04 (the 64-bit time_t rename).
#
#    `apt-get upgrade` applies the security updates the pinned base digest is
#    missing (e.g. glibc 2.39-0ubuntu8.8 -> 8.9, which fixes six CVEs). After
#    this the image has zero *fixable* CVEs; the residual are base-OS packages
#    with no upstream patch (glibc/perl/tar/zlib/passwd/libudev1), present in
#    any glibc image - distroless was measurably worse (Debian glibc carries
#    more unfixed legacy CVEs).
RUN DEBIAN_FRONTEND=noninteractive apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
       libssl3t64 \
       libstdc++6 \
       libgcc-s1 \
       libjemalloc2 \
       ca-certificates \
       netbase \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y \
    && rm -rf /var/lib/apt/lists/*

# 4. Copy libsecp256k1 from builder
COPY --from=builder /usr/local/lib/libsecp256k1* /usr/local/lib/
RUN ldconfig

# 5. Copy compiled binaries from builder
COPY --from=builder /app/out/main.exe /usr/local/bin/dio
COPY --from=builder /app/out/dashboard.exe /usr/local/bin/dio-dashboard
COPY --from=builder /app/out/dio_persist.exe /usr/local/bin/dio-persist
COPY --from=builder /app/out/lane.exe /usr/local/bin/dio-lane
COPY --from=builder /app/out/executor.exe /usr/local/bin/dio-executor

# 5a. Optional Lighter signer shared library (linux/amd64). The directory is
#     empty unless the image was built with INCLUDE_LIGHTER_SIGNER=1 (see stage
#     1b); the runtime loader only touches it when a Lighter symbol runs.
COPY --from=lighter_signer /app/signer-out/ /opt/lighter-signer/

# 5b. Entrypoint guard. Refuses to start the engine when no config is mounted,
#     instead of failing later inside the config parser.
COPY scripts/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod 0755 /usr/local/bin/docker-entrypoint.sh

# Persistence sidecar launcher. Starts [dio-persist] as a child of the engine container
# (same /app/data mount, same /tmp socket) and then execs the engine.
COPY scripts/docker-sidecar.sh /usr/local/bin/dio-sidecar
RUN chmod 0755 /usr/local/bin/dio-sidecar

# 5b'. Strategy files. The engine resolves each config entry's `strategy` to
#      strategies/<name>.strategy, then .json. Baked into the image at
#      /app/strategies (the engine's cwd).
COPY --from=builder /app/strategies /app/strategies

# 5c. Third-party license notices. Required by the licenses of the bundled
#     libraries; the opam manifest is generated from the exact build switch.
COPY licenses/ /usr/share/licenses/dio/
COPY --from=builder /app/opam-packages.txt /usr/share/licenses/dio/opam-packages.txt
COPY src/foundation/README.md /usr/share/licenses/dio/foundation-README.md

# 5d. Starter kit. Lets someone with only the image create a working setup
#     without cloning the repository.
COPY config.example.json .env.example compose.yaml /usr/share/doc/dio/

# 6. Setup non-root runtime user (UID/GID 1000, matching the host bind mounts)
#    and directories. Ubuntu 24.04 already ships UID/GID 1000 as `ubuntu`, so
#    reuse it rather than failing; create `dio` only when the slot is free.
#    Run as the numeric UID so the username does not matter.
RUN (getent group 1000 >/dev/null || groupadd -g 1000 dio) \
    && (getent passwd 1000 >/dev/null || useradd -u 1000 -g 1000 -s /bin/false -M dio) \
    && mkdir -p /var/run/dio /app/data \
    && chown -R 1000:1000 /var/run/dio /app

WORKDIR /app

# 7. Use jemalloc to prevent glibc arena fragmentation in OCaml 5
ENV LD_PRELOAD=libjemalloc.so.2

# 8. jemalloc tuning: fast dirty/muzzy page decay, limited arenas for OCaml 5
ENV MALLOC_CONF="dirty_decay_ms:1000,muzzy_decay_ms:1000,narenas:2"

# 9. OCaml runtime GC tuning. Verified against this OxCaml runtime
#    (oxcaml-compiler.5.2.0minus40) with Gc.get ():
#      s = minor_heap_size, in words per domain (OxCaml default 1M words = 8MB)
#      o = space_overhead, major-GC pacing (OxCaml default 80)
#      O = max_overhead, compaction trigger (OxCaml default 500; >=1000000
#          disables compaction)
#    h is not a runtime parameter (silently ignored) and w had no observable
#    effect, so both are omitted. a (allocation_policy) is likewise a no-op in
#    OCaml 5. Sweep s and o with test/engine/perf/sweep_gc_params.sh; do not
#    sweep a.
#    NB: the gc block in config.json is the single source of truth. It is applied
#    in every spawned domain via Gc.set (engine/config.ml apply_gc_config). Do NOT
#    set OCAMLRUNPARAM here: any domain that spawns before/without that call would
#    silently inherit it, and a 256MB minor heap produced multi-ms pauses.

# 9a. Lighter signer library path. The .so is absent from the default image
#     (build with INCLUDE_LIGHTER_SIGNER=1 to include it); the loader warns and
#     only fails if a Lighter symbol is actually signed.
ENV LIGHTER_SIGNER_LIB_PATH=/opt/lighter-signer/lighter-signer-linux-amd64

# 10. Expose metrics broadcast port
EXPOSE 8080

# 11. Run as non-root user (numeric UID 1000; the name is `ubuntu` on 24.04)
USER 1000

# 12. Entrypoint guard + default command
ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
CMD ["dio"]
