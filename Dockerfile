FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -buildvcs=false -trimpath -ldflags='-s -w' -o /out/db-gateway .
FROM debian:bookworm-slim
RUN apt-get update && apt-get install --no-install-recommends -y ca-certificates && rm -rf /var/lib/apt/lists/* && mkdir /data && chown 65532:65532 /data
COPY --from=build /out/db-gateway /usr/local/bin/db-gateway
USER 65532:65532
EXPOSE 8080 15432 16379 27017 19000 18123
VOLUME ["/data"]
ENTRYPOINT ["/usr/local/bin/db-gateway","-listen","0.0.0.0:8080","-db","/data/config.db"]
