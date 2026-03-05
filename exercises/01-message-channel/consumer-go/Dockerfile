# ---- Build Stage ----
FROM golang:1.22-alpine AS builder

WORKDIR /app

COPY go.mod go.sum* ./
RUN go mod download 2>/dev/null || go mod tidy

COPY main.go .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o consumer .

# ---- Runtime Stage ----
FROM scratch

COPY --from=builder /app/consumer /consumer

ENTRYPOINT ["/consumer"]
