# Conformance test image: bundles dgw-conformance (fake Discord + dgw) and the
# TypeScript client adapter so any RabbitMQ broker can run the full suite:
#
#   docker build -f test/conformance/Dockerfile -t dgw-conformance .
#   docker run --rm --network host \
#     -e AMQP_URL=amqp://guest:guest@127.0.0.1:5672/ \
#     -e RABBITMQ_ADMIN_URL=http://guest:guest@127.0.0.1:15672 \
#     dgw-conformance
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/dgw-conformance ./cmd/dgw-conformance
COPY internal ./internal
COPY spec ./spec
COPY test/fakediscord ./test/fakediscord
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags "-s -w" -o /out/dgw-conformance ./cmd/dgw-conformance

FROM node:22-alpine
WORKDIR /app
COPY --from=build /out/dgw-conformance /usr/local/bin/dgw-conformance
COPY clients/typescript/package.json clients/typescript/package-lock.json ./clients/typescript/
RUN npm --prefix clients/typescript ci
COPY clients/typescript ./clients/typescript
ENTRYPOINT ["/usr/local/bin/dgw-conformance"]
CMD ["--client", "node /app/clients/typescript/test/conformance.ts"]
