.PHONY: test simulate build clean

test:
	go test -v -timeout 5s ./pkg/crdt/...

simulate:
	go run ./cmd/simulator/main.go

build:
	go build -o bin/node.exe ./cmd/node
	go build -o bin/simulator.exe ./cmd/simulator

clean:
	rm -rf bin/
