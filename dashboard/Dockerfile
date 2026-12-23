# Built from the repository root: see ../compose.yaml.
FROM node:22-alpine AS web
WORKDIR /web
COPY dashboard/web/package.json dashboard/web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY dashboard/web/ ./
RUN npm run build

FROM golang:1.26-alpine AS build
WORKDIR /src
# Dependencies first, so a code change does not download them again.
COPY go.mod ./
COPY dashboard/go.mod dashboard/go.sum ./dashboard/
RUN cd dashboard && go mod download
COPY internal ./internal
COPY dashboard/cmd ./dashboard/cmd
COPY dashboard/internal ./dashboard/internal
RUN cd dashboard && CGO_ENABLED=0 go build -o /out/ ./cmd/...

# One image with both programs; compose picks which one a container runs.
FROM alpine:3.22
RUN adduser -D app && mkdir /data && chown app /data
COPY --from=build /out/ /usr/local/bin/
COPY --from=web /web/dist /srv/web
USER app
