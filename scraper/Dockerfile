FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ethcsv .

FROM scratch
# HTTPS to the RPC node needs CA certificates
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /out/ethcsv /ethcsv
USER 65532:65532
WORKDIR /data/landing
ENTRYPOINT ["/ethcsv"]
CMD ["-help"]
