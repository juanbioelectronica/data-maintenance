FROM golang:1.25-alpine

WORKDIR /app

# Add environment variable for Go proxy
ARG GOPROXY
ENV GOPROXY=${GOPROXY}

# Copy go.mod, go.sum first for better caching [not expected to change often]
COPY go.mod go.sum ./
RUN go mod download

# Copy the rest of the source code
COPY . .

# Build the application
RUN go build -o data_maintenance

# Run the application
CMD ["./data_maintenance"]

