# Auspex replica image. Small and static: build with Go, run on distroless.
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
COPY migrations ./migrations
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" -o /out/auspex ./cmd/auspex

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/auspex /auspex
USER nonroot
ENTRYPOINT ["/auspex"]
