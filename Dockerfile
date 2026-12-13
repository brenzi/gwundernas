FROM docker.io/library/rust:1.100-slim-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked

FROM docker.io/library/debian:trixie-20261123-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --home-dir /data gwundernas \
 && mkdir /data && chown gwundernas /data
COPY --from=build /src/target/release/gwundernas /usr/local/bin/gwundernas
USER gwundernas
WORKDIR /data
VOLUME /data
EXPOSE 8090
ENTRYPOINT ["gwundernas"]
CMD ["--config", "/etc/gwundernas.toml", "run"]
