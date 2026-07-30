.PHONY: test vet build nebulasql server clean

test:
	go test ./...

vet:
	go vet ./...

build:
	go build -o bin/nebulastore ./cmd/server
	go build -o bin/nebulasql ./cmd/nebulasql

nebulasql:
	go run ./cmd/nebulasql --data ./data

server:
	go run ./cmd/server --data ./data

clean:
	rm -rf bin data *.db *.log
