FROM golang:1.24 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /engine .

FROM gcr.io/distroless/static-debian12
COPY --from=build /engine /engine
ENV DB_PATH=/data/engine.db PORT=8080
EXPOSE 8080
ENTRYPOINT ["/engine", "serve"]
