# syntax=docker/dockerfile:1

# --- build stage -----------------------------------------------------------
FROM golang:1.27 AS build

WORKDIR /src

# Cache module downloads separately from source changes.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
        -ldflags "-s -w -X main.version=${VERSION}" \
        -o /out/agent-queue ./cmd/agent-queue
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
        -ldflags "-s -w" \
        -o /out/aq ./cmd/aq

# --- runtime stage ---------------------------------------------------------
FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/agent-queue /usr/local/bin/agent-queue
COPY --from=build /out/aq /usr/local/bin/aq

EXPOSE 9090
USER nonroot:nonroot
# Distroless has no shell or curl; use the bundled CLI to probe /healthz.
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD ["/usr/local/bin/aq", "ping", "--addr", "http://127.0.0.1:9090"]
ENTRYPOINT ["/usr/local/bin/agent-queue"]
