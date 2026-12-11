FROM golang:1.26 AS builder
WORKDIR /workspace
COPY . .
RUN CGO_ENABLED=0 go build -mod=vendor -o kube-scheduler ./cmd/scheduler

FROM gcr.io/distroless/static:nonroot
COPY --from=builder /workspace/kube-scheduler /usr/local/bin/kube-scheduler
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/kube-scheduler"]