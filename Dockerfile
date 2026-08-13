FROM golang:1.23 AS builder
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/goflow ./cmd/goflow

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=builder /out/goflow /app/goflow
EXPOSE 8080
ENTRYPOINT ["/app/goflow", "-server", "-port", "8080"]
