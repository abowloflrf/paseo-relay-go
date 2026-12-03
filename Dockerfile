FROM golang:1.27-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY main.go ./
COPY relay/ ./relay/
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /paseo-relay .

FROM alpine:3.24

COPY --from=build /paseo-relay /paseo-relay
USER 65532:65532
EXPOSE 8787
ENTRYPOINT ["/paseo-relay"]
CMD ["-addr", ":8787"]
