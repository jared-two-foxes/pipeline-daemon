FROM rust:1-bookworm AS tools
# Keep formatting available for retained jobs whose baseline predates tools manifests.
RUN rustup component add rustfmt clippy && cargo fmt --version && cargo clippy --version
RUN cargo install --locked sqlx-cli --version '=0.8.6' --no-default-features --features postgres,rustls
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --locked --release -p linear-ticket-worker \
 && cargo install --locked --git https://github.com/jared-two-foxes/conductor.git \
 && cargo install --locked --git https://github.com/jared-two-foxes/executor.git \
 && cargo install --locked --git https://github.com/jared-two-foxes/review.git review-cli

FROM node:24-trixie
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-venv gcc-14 g++-14 libsdl2-dev libgl-dev pkg-config \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/scaffold \
 && /opt/scaffold/bin/pip install git+https://github.com/jared-two-foxes/scaffold.git \
 && npm install --prefix /opt/node22 node@22 \
 && /opt/node22/node_modules/.bin/node --version \
 && npm install --global @bazel/bazelisk@1.28.1 @earendil-works/pi-coding-agent

# build-worker.sh passes the resolved SHA to invalidate this layer when main advances.
ARG DELIVERY_REV=main
RUN git init /opt/delivery \
 && git -C /opt/delivery fetch --depth=1 https://github.com/jared-two-foxes/delivery-pipeline.git "$DELIVERY_REV" \
 && git -C /opt/delivery checkout --detach FETCH_HEAD
COPY --from=tools /usr/local/cargo /usr/local/cargo
COPY --from=tools /usr/local/rustup /usr/local/rustup
COPY --from=tools /build/target/release/linear-ticket-worker /usr/local/bin/linear-ticket-worker
ENV PATH="/opt/scaffold/bin:/usr/local/cargo/bin:${PATH}" \
    RUSTUP_HOME=/usr/local/rustup \
    PI_DELIVERY_MCP_SERVER=/opt/delivery/mcp/start.mjs \
    PI_CODING_AGENT_DIR=/opt/pi-agent
WORKDIR /opt/delivery
COPY verification.mjs worker/input-request.mjs worker/continuation-smoke.mjs ./
COPY worker/scaffold-launcher.py worker/scaffold-smoke.py /opt/worker/
# The worker copies this agent directory to /tmp. pi install would save ../delivery.
RUN mv /opt/scaffold/bin/scaffold /opt/scaffold/bin/scaffold-real \
 && install -m 0755 /opt/worker/scaffold-launcher.py /opt/scaffold/bin/scaffold \
 && npm ci --include=peer \
 && npm install --no-save --package-lock=false @sinclair/typebox@0.34 \
 && node mcp/start.mjs --check \
 && node continuation-smoke.mjs \
 && /opt/scaffold/bin/python /opt/worker/scaffold-smoke.py \
 && mkdir -p /opt/pi-agent \
 && echo '{"packages":["/opt/delivery"]}' > /opt/pi-agent/settings.json \
 && chmod -R a+rX /opt/pi-agent
COPY worker/delivery-ready.js /opt/pi-agent/extensions/delivery-ready.js
RUN npm install --prefix /opt/npm npm@12.2.3
ENV PATH="/opt/npm/node_modules/.bin:${PATH}"
ENTRYPOINT ["/usr/local/bin/linear-ticket-worker"]
