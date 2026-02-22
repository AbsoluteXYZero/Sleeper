FROM golang:1.24-alpine AS builder
WORKDIR /build
COPY . .
RUN go mod tidy && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-w -s" -o sleeper .

FROM alpine:3.20
RUN apk --no-cache add ca-certificates
COPY --from=builder /build/sleeper /usr/local/bin/sleeper
EXPOSE 8080
ENTRYPOINT ["sleeper"]
