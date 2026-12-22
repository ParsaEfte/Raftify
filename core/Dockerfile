FROM golang:1.24.3 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY wire ./wire
RUN CGO_ENABLED=0 go build -trimpath -o /core ./cmd
FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /core /core
USER 65532:65532
ENTRYPOINT ["/core"]
