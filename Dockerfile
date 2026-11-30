ARG GO_VERSION=1.26.3
FROM golang:${GO_VERSION}-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -mod=readonly -buildvcs=false -trimpath -ldflags="-s -w -X main.version=$(cat VERSION)" -o /out/metricflow ./cmd/metricflow
FROM scratch
WORKDIR /app
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/metricflow /app/metricflow
USER 65532:65532
ENV HTTP_ADDR=:8080 PPROF_ADDR=""
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=3s --start-period=10s CMD ["/app/metricflow", "-healthcheck"]
ENTRYPOINT ["/app/metricflow"]
