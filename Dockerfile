# syntax=docker/dockerfile:1
FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY go.mod ./
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /out/conduit-broker ./cmd/broker \
 && CGO_ENABLED=0 GOOS=linux go build -o /out/conduit-agent  ./cmd/agent  \
 && CGO_ENABLED=0 GOOS=linux go build -o /out/conduit-bench  ./cmd/bench

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/conduit-broker /usr/local/bin/conduit-broker
COPY --from=build /out/conduit-agent  /usr/local/bin/conduit-agent
COPY --from=build /out/conduit-bench  /usr/local/bin/conduit-bench
VOLUME ["/data"]
EXPOSE 9092
ENTRYPOINT ["/usr/local/bin/conduit-broker"]
CMD ["-addr=:9092", "-data-dir=/data"]
