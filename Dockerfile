# Common Core component of the platform and the simulated local renderer of
# sensory effects. Build context: this repository.

FROM golang:1.25-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -o /out/ ./cmd/aop-cc ./cmd/sensory-effect-renderer-sim

FROM alpine:3.22
COPY --from=builder /out/aop-cc /out/sensory-effect-renderer-sim /usr/local/bin/
USER nobody
CMD ["aop-cc"]
