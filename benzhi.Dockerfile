FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY . .
RUN CGO_ENABLED=0 go build -o /eventbusd ./cmd/eventbusd

FROM gcr.io/distroless/static-debian12
COPY --from=build /eventbusd /eventbusd
EXPOSE 8230
ENTRYPOINT ["/eventbusd"]
