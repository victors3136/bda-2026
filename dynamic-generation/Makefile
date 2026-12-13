.PHONY: dataset build test deploy stop destroy

dataset:
	test -d .venv || (python3 -m venv .venv && .venv/bin/pip install -q pyarrow)
	.venv/bin/python prepare_dataset.py

build:
	cd producer && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -tags lambda.norpc -o build/bootstrap .

test:
	cd producer && go test ./...

deploy: build
	terraform -chdir=terraform init -input=false
	terraform -chdir=terraform apply

stop:
	terraform -chdir=terraform apply -var running=false

destroy:
	terraform -chdir=terraform destroy
