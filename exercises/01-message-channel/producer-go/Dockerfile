# ---- Build Stage ----
FROM golang:1.22-alpine AS builder

WORKDIR /app

# Download dependencies first (layer caching)
COPY go.mod go.sum* ./
RUN go mod download 2>/dev/null || go mod tidy

# Build a static binary
COPY main.go .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o producer .

# ---- Runtime Stage ----
# scratch = empty image, ~0 bytes. Our binary IS the entire container.
FROM scratch

COPY --from=builder /app/producer /producer

ENTRYPOINT ["/producer"]
