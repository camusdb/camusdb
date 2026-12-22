# Pin the build stage to the NATIVE build platform: running the .NET SDK under QEMU
# emulation throws MSB4184 GetTargetPlatformIdentifier(''). The publish still targets
# the image's architecture: crossgen2 cross-compiles ReadyToRun code for TARGETARCH
# from the native SDK, so no emulation is needed.
#
# The image runs on .NET 11, so the build stage uses the .NET 11 SDK and publishes the net11.0
# build of the server (-p:CamusDBTestFramework=net11.0, the switch that also builds the tests for
# net11.0). The .NET 11 runtime does not use the ReadyToRun code of a net10.0 build: it compiles
# those methods again with the JIT. The net11.0 build also has runtime async.
FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:11.0 AS build-env

# Set by BuildKit to the architecture of the image being built (amd64, arm64).
ARG TARGETARCH

RUN rm -fr /src && mkdir -p /src
COPY CamusDB.Extensions.Abstractions /src/CamusDB.Extensions.Abstractions/
COPY CamusDB.Extensions.Inline /src/CamusDB.Extensions.Inline/
COPY CamusDB.Core /src/CamusDB.Core/
COPY CamusDB.Grpc.Contracts /src/CamusDB.Grpc.Contracts/
COPY CamusDB /src/CamusDB/

# Scrub host-built obj/bin that slipped into the context; a host-restored
# obj/project.assets.json poisons the in-container restore for the target arch
# (MSB4184: GetTargetPlatformIdentifier('') cannot be evaluated).
RUN find /src \( -type d -name obj -o -type d -name bin \) -prune -exec rm -rf {} +

# ReadyToRun precompiles the app and its NuGet dependencies to native code, which cuts JIT work on
# the first requests after a node starts or rejoins. Tiered compilation stays on, so hot methods are
# still recompiled with dynamic PGO and steady-state throughput is unchanged. R2R code is per-RID,
# so the publish targets the image's architecture and carries only that RID's native assets.
# The publish names CamusDB.csproj so a solution file in the folder cannot be published in its place: a
# solution build compiles the projects it does not list, such as CamusDB.Core, in their default Debug
# configuration.
RUN case "$TARGETARCH" in \
      amd64) RID=linux-x64 ;; \
      arm64) RID=linux-arm64 ;; \
      *) echo "Unsupported TARGETARCH '$TARGETARCH' (build with BuildKit: amd64 or arm64)" >&2; exit 1 ;; \
    esac \
  && cd /src/CamusDB/ \
  && dotnet publish CamusDB.csproj --configuration Release --runtime "$RID" --no-self-contained \
       -p:PublishReadyToRun=true -p:RunAnalyzers=false -p:CamusDBTestFramework=net11.0 -o /app

# The .NET 11 image is based on Ubuntu 26.04 (resolute).
FROM mcr.microsoft.com/dotnet/aspnet:11.0 AS runtime
WORKDIR /app

# Chaos-testing tools: tc/netem (iproute2) and iptables let an orchestrator inject network
# latency/loss and partitions via `docker exec` when the container runs with NET_ADMIN.
# Installed early so the layer caches independently of the application layers below.
RUN apt-get update \
  && apt-get install -y --no-install-recommends iproute2 iptables \
  && rm -rf /var/lib/apt/lists/*

EXPOSE 5095
EXPOSE 5096
EXPOSE 7070
EXPOSE 7141

COPY --from=build-env /app .
COPY docker/config.cluster.yml /app/Config/config.yml
COPY docker/certs/development-certificate.pfx /app/certificate.pfx

# Trust the self-signed dev cert so inter-node Raft gRPC (which defaults to TLS and has no
# insecure-validation bypass) accepts peer certificates. The cert's SANs cover the node IPs
# (see docker/certs/san.cnf); installing it as a CA anchor satisfies chain validation.
COPY docker/certs/development-certificate.crt /usr/local/share/ca-certificates/camus-dev.crt
RUN update-ca-certificates

ARG CAMUS_RAFT_NODENAME
ARG CAMUS_RAFT_NODEID
ARG CAMUS_RAFT_HOST
ARG CAMUS_RAFT_PORT
ARG CAMUS_HTTP_PORT
ARG CAMUS_INITIAL_CLUSTER
ARG CAMUS_INITIAL_CLUSTER_PARTITIONS

ENV DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS=1
ENV CAMUS_RAFT_NODENAME="$CAMUS_RAFT_NODENAME"
ENV CAMUS_RAFT_NODEID="$CAMUS_RAFT_NODEID"
ENV CAMUS_RAFT_HOST="$CAMUS_RAFT_HOST"
ENV CAMUS_RAFT_PORT="$CAMUS_RAFT_PORT"
ENV CAMUS_HTTP_PORT="$CAMUS_HTTP_PORT"
ENV CAMUS_INITIAL_CLUSTER="$CAMUS_INITIAL_CLUSTER"
ENV CAMUS_INITIAL_CLUSTER_PARTITIONS="$CAMUS_INITIAL_CLUSTER_PARTITIONS"

RUN mkdir -p /data

# A node with no peers (a one-node cluster at replication factor 1) gets no --initial-cluster flag at
# all: the option parser refuses a flag with no value, and static discovery of nobody is the same as
# omitting the flag.
#
# Extra CLI flags appended verbatim (word-split) at the end of the command line, so a container
# can opt into flags the fixed list doesn't cover without rebuilding the image — e.g.
# CAMUS_EXTRA_ARGS="--join-existing true" boots the node as a runtime joiner of the cluster
# seeded by CAMUS_INITIAL_CLUSTER. Empty by default: the command line is unchanged.
ENV CAMUS_EXTRA_ARGS=""

ENTRYPOINT ["sh", "-c", "exec dotnet CamusDB.dll \
  --mode=cluster \
  --http-port=${CAMUS_HTTP_PORT:-5095} \
  --raft-nodename=${CAMUS_RAFT_NODENAME} \
  --raft-nodeid=${CAMUS_RAFT_NODEID:-1} \
  --raft-host=${CAMUS_RAFT_HOST} \
  --raft-port=${CAMUS_RAFT_PORT:-7070} \
  --https-certificate=/app/certificate.pfx \
  --raft-certificate=/app/certificate.pfx \
  --initial-cluster-partitions=${CAMUS_INITIAL_CLUSTER_PARTITIONS:-3} \
  ${CAMUS_INITIAL_CLUSTER:+--initial-cluster ${CAMUS_INITIAL_CLUSTER}} \
  ${CAMUS_EXTRA_ARGS}"]
