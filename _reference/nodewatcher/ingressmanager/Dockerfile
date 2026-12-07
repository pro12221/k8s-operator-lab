FROM golang:1.26 AS builder
WORKDIR /app
COPY . .
RUN CGO_ENABLED=0 go build -o ingress-manager ./ingressmanager

FROM gcr.io/distroless/static:nonroot
WORKDIR /app
COPY --from=builder /app/ingress-manager .
CMD ["./ingress-manager"]
