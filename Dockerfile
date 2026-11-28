FROM golang:1.25.14-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /build/ ./cmd/raftkv ./cmd/kv ./cmd/lab

FROM debian:bookworm-slim
COPY --from=build /build/ /usr/local/bin/
ENTRYPOINT ["raftkv"]
