# docker build --target server -t chronos-server .
# docker build --target chaos -t chronos-chaos .     # the cluster experiment's workers and driver (cmd/chaos)
FROM node:24-alpine AS ui
WORKDIR /src/ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci
COPY ui ./
RUN npm run build

FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
COPY --from=ui /src/ui/dist ui/dist
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/chronos-server ./cmd/chaos ./examples/order

FROM postgres:17 AS chaos
WORKDIR /chronos
COPY --from=build /out/chaos /usr/local/bin/chaos
COPY chaos/invariants.sql chaos/invariants.sql
USER 65532:65532
ENTRYPOINT ["chaos"]

# the example worker for compose.yml
FROM gcr.io/distroless/static-debian12:nonroot AS example
COPY --from=build /out/order /order
ENTRYPOINT ["/order"]

FROM gcr.io/distroless/static-debian12:nonroot AS server
COPY --from=build /out/chronos-server /chronos-server
EXPOSE 8080
ENTRYPOINT ["/chronos-server"]
