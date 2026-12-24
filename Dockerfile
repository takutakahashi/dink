FROM --platform=$BUILDPLATFORM golang:1.25-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd/ cmd/
COPY internal/ internal/

ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -mod=readonly -trimpath -ldflags="-s -w" -o /out/dink ./cmd/dink

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/dink /usr/local/bin/dink
ENTRYPOINT ["/usr/local/bin/dink"]
