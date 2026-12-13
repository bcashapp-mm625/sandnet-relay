FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /relay .

FROM alpine:3.20
WORKDIR /srv
COPY --from=build /relay /relay
COPY version.json SANDNet.apk ./
EXPOSE 8080
CMD ["/relay"]
