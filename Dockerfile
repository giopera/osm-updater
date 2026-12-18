FROM golang:1.25-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/osm-updater ./cmd/osm-updater \
 && mkdir -p /out/data

# Static binary on a minimal base (CA certificates, no shell).
FROM gcr.io/distroless/static-debian12
COPY --from=build /out/osm-updater /usr/local/bin/osm-updater
# Same uid as earlier images, so an existing /data volume stays writable.
COPY --from=build --chown=10001:10001 /out/data /data
USER 10001:10001
ENV DATA_DIR=/data
VOLUME ["/data"]
EXPOSE 8000
ENTRYPOINT ["/usr/local/bin/osm-updater"]
CMD ["loop"]
