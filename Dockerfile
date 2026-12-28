# One self-contained image; no DB, web or sidecar container is required.
FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -buildvcs=false -trimpath -ldflags='-s -w' -o /out/db-gateway ./cmd/db-gateway && mkdir -p /out/data && chmod 0700 /out/data

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/db-gateway /usr/local/bin/db-gateway
COPY --chown=65532:65532 --from=build /out/data /data
USER 65532:65532
EXPOSE 8080 15432 16379 27017 19000 18123
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/db-gateway","-listen","0.0.0.0:8080","-db","/data/config.db"]
