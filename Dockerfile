# ---------- Stage 1: build ----------
# Match this version to the one `go version` prints on your machine.
FROM golang:1.26-alpine AS build

WORKDIR /src

# Copy only the module files first so Docker caches downloaded dependencies.
# go.sum* (with the star) doesn't fail when go.sum doesn't exist yet,
# which is the case in week 1 when you only use the standard library.
COPY go.mod go.sum* ./
RUN go mod download

# Now copy the rest of the code and build one static binary.
COPY . .
RUN CGO_ENABLED=0 go build -o /out/server ./cmd/server

# ---------- Stage 2: run ----------
# A tiny image with no shell and no package manager: just your binary.
FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/server /server

EXPOSE 8080
USER nonroot:nonroot
ENTRYPOINT ["/server"]