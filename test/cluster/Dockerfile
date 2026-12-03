# Lean image for the cluster integration test (server binary only, no UI).
# Build from the repository root:
#   docker build -f test/cluster/Dockerfile -t goraphdb-cluster-test .
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /graphdb-ui ./cmd/graphdb-ui

FROM alpine:3.20
COPY --from=build /graphdb-ui /usr/local/bin/graphdb-ui
ENTRYPOINT ["/usr/local/bin/graphdb-ui"]
