FROM rust:1.95-slim-trixie AS chef

ARG NO_CHEF=false
ENV NO_CHEF=${NO_CHEF}

# Make crate downloads resilient to transient crates.io blips in CI. Force
# HTTP/1.1 (libcurl's HTTP/2 multiplexing intermittently fails with
# "[16] Error in the HTTP2 framing layer") and retry more before giving up.
ENV CARGO_HTTP_MULTIPLEXING=false
ENV CARGO_NET_RETRY=10

ENV NODE_VERSION=24.14.0
ENV NVM_DIR=/root/.nvm

# We only pay the installation cost once, 
# it will be cached from the second build onwards
RUN apt-get update -qq && \
  DEBIAN_FRONTEND=noninteractive apt-get install -yqq libclang-dev cmake curl build-essential libpq-dev pkg-config make perl wget zip unzip --no-install-recommends && \
  curl -o- https://raw.githubusercontent.com/nvm-sh/nvm/v0.40.1/install.sh | bash && \
  . "$NVM_DIR/nvm.sh" && nvm install ${NODE_VERSION}  && \
  . "$NVM_DIR/nvm.sh" && nvm use v${NODE_VERSION}  && \
  . "$NVM_DIR/nvm.sh" && nvm alias default v${NODE_VERSION}  && \
  node -v && npm -v

ENV PATH="/root/.nvm/versions/node/v${NODE_VERSION}/bin/:${PATH}"

RUN $NO_CHEF || cargo install cargo-chef

WORKDIR /app

FROM chef AS planner
COPY . .
RUN ($NO_CHEF && touch recipe.json) || cargo chef prepare  --recipe-path recipe.json

FROM chef AS builder

COPY --from=planner /app/recipe.json recipe.json
# Build dependencies - this is the caching Docker layer!
RUN $NO_CHEF || cargo chef cook --all-features --locked --recipe-path recipe.json
# Build application
COPY . .

ENV SQLX_OFFLINE=true
RUN cargo build --all-features --locked --bin lakekeeper

# our final base
FROM gcr.io/distroless/cc-debian13:nonroot AS base


FROM busybox:1.38.0 AS cleaner
# small diversion through busybox to remove some files
# (no rm in distroless)

COPY --from=base / /clean

RUN rm -r /clean/usr/lib/*-linux-gnu/libgomp*  \
  /clean/usr/lib/*-linux-gnu/libssl*  \
  /clean/usr/lib/*-linux-gnu/libstdc++* \
  /clean/usr/lib/*-linux-gnu/engines-3 \
  /clean/usr/lib/*-linux-gnu/libcrypto.so.3 \
  /clean/usr/lib/*-linux-gnu/gconv \
  /clean/var/lib/dpkg/status.d/libgomp1*  \
  /clean/var/lib/dpkg/status.d/libssl3*  \
  /clean/var/lib/dpkg/status.d/libstdc++6* \
  /clean/usr/share/doc/libssl3* \
  /clean/usr/share/doc/libstdc++6 \
  /clean/usr/share/doc/libgomp1


FROM scratch

ARG EXPIRES=Never
LABEL maintainer="moderation@vakamo.com" quay.expires-after=${EXPIRES}

# everything is read-only, /tmp included: Lakekeeper writes no files at runtime
COPY --chmod=555 --from=cleaner /clean /

# copy the build artifact from the build stage
COPY --chmod=555 --from=builder /app/target/debug/lakekeeper /home/nonroot/lakekeeper

# run as the nonroot user of the distroless base image
USER 65532:65532

# # set the startup command to run your binary
ENTRYPOINT ["/home/nonroot/lakekeeper"]
