FROM golang:1.26.12-bookworm AS build

WORKDIR /src
ARG PDW_GIT_SHA=""
ARG GIT_SHA=""
ARG SOURCE_COMMIT=""
ARG GIT_COMMIT=""
ARG COMMIT_SHA=""
ARG COOLIFY_GIT_COMMIT=""
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN git_sha="${PDW_GIT_SHA:-${SOURCE_COMMIT:-${GIT_SHA:-${GIT_COMMIT:-${COMMIT_SHA:-${COOLIFY_GIT_COMMIT:-unknown}}}}}}" \
    && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X github.com/zachlatta/personal-data-warehouse/app/internal/buildinfo.gitSHA=${git_sha}" -o /out/pdw-mcp ./cmd/pdw-mcp

# Not distroless: the screen guard (internal/screenguard) runs tesseract to read
# the text in a screen image and libheif to open the Macs' HEIC. Without them the
# app stores no screen image at all.
FROM debian:trixie-slim

RUN apt-get update -qq \
    && apt-get install -y -qq --no-install-recommends \
        ca-certificates \
        libheif-examples \
        libheif-plugin-dav1d \
        libheif-plugin-libde265 \
        tesseract-ocr \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 65532 --user-group --create-home --shell /usr/sbin/nologin nonroot
USER 65532:65532
WORKDIR /home/nonroot

COPY --from=build /out/pdw-mcp /pdw-mcp
EXPOSE 8080
ENTRYPOINT ["/pdw-mcp"]
