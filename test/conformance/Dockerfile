# Conformance test image: bundles the conformance runner (fake Discord + dgw)
# and the TypeScript core's adapter so any RabbitMQ broker can run the full
# suite:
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
COPY internal ./internal
COPY spec ./spec
COPY test/fakediscord ./test/fakediscord
COPY test/conformance/*.go ./test/conformance/
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags "-s -w" -o /out/dgw-conformance ./test/conformance

FROM node:22-alpine
WORKDIR /app
COPY --from=build /out/dgw-conformance /usr/local/bin/dgw-conformance
COPY core/typescript/package.json core/typescript/package-lock.json ./core/typescript/
RUN npm --prefix core/typescript ci --omit=dev
COPY core/typescript/src ./core/typescript/src
COPY test/conformance/typescript ./test/conformance/typescript
ENTRYPOINT ["/usr/local/bin/dgw-conformance"]
CMD ["--client", "node /app/test/conformance/typescript/conformance.mts"]
