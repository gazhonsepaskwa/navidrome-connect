FROM golang:1.26-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /navidrome-connect . \
    && install -d -o 65532 -g 65532 -m 0700 /data

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /navidrome-connect /navidrome-connect
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
ENV CONNECT_ADDR=:4534 CONNECT_DB=/data/connect.db
EXPOSE 4534
ENTRYPOINT ["/navidrome-connect"]
