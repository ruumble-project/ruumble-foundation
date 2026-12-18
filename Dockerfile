# One node of Ruumble Foundation: docker build -t ruumble-foundation .
# Runs as distroless's nonroot (uid and gid 65532). /data (the stored state) and /run/ruumble (the API socket,
# ADR-0031) belong to it, so empty volumes mounted there do too. The socket is 0660: the service's container joins
# group 65532 (group_add) to reach it.
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# a release names itself: --build-arg VERSION=0.1.0 (release.yml)
ARG VERSION=""
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-X main.version=${VERSION}" -o /foundation ./cmd/foundation
RUN mkdir -p /out/data /out/run/ruumble

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /foundation /foundation
COPY --from=build --chown=65532:65532 /out/ /
EXPOSE 64738/tcp 64739/udp
ENTRYPOINT ["/foundation"]
