FROM node:24-alpine AS frontend
WORKDIR /web
COPY web/package*.json ./
RUN npm ci
COPY web/ ./
RUN npm run build

FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
COPY --from=frontend /web/dist web/dist
RUN CGO_ENABLED=0 go build -tags release -trimpath -o /platform .

FROM alpine:3.22
COPY --from=build /platform /usr/local/bin/platform
USER 65532:65532
ENTRYPOINT ["platform"]
