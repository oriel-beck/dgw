# dgw: one static binary on a distroless base.
#   docker build -t dgw .
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY spec ./spec
ARG VERSION=dev
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/dgw ./cmd/dgw \
 && mkdir -p /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/dgw /usr/local/bin/dgw
# The SQLite file lives in /data; mount a volume there.
COPY --from=build --chown=65532:65532 /out/data /data
ENV SQLITE_PATH=/data/dgw.db \
    REST_LISTEN=0.0.0.0:8833
VOLUME /data
EXPOSE 8833
HEALTHCHECK --interval=15s --timeout=6s --start-period=60s --retries=3 CMD ["/usr/local/bin/dgw", "health"]
ENTRYPOINT ["/usr/local/bin/dgw"]
CMD ["all"]
