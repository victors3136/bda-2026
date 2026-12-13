.PHONY: setup dataset broker build test validate plan apply preflight verify destroy

AWS_PROFILE ?= cluj-terraform
AWS_REGION ?= eu-central-1

setup:
	python3 -m venv .venv
	.venv/bin/python -m pip install -r requirements.txt

dataset:
	.venv/bin/python scripts/prepare_dataset.py

broker:
	python3 scripts/prepare_broker.py

build:
	bash producer/build.sh

test:
	cd producer && ROAD_SNAPSHOT_TEST_PATH="$$PWD/../data/roads.json" go test -race ./...
	cd producer && go vet ./...
	terraform -chdir=terraform test

validate:
	terraform -chdir=terraform init -backend=false -input=false
	terraform -chdir=terraform fmt -check -recursive
	terraform -chdir=terraform validate

plan:
	terraform -chdir=terraform plan

apply:
	terraform -chdir=terraform apply

preflight:
	aws sts get-caller-identity --profile $(AWS_PROFILE) --region $(AWS_REGION) --no-cli-pager

verify:
	python3 scripts/check_deployment.py --profile $(AWS_PROFILE) --region $(AWS_REGION)

destroy:
	terraform -chdir=terraform destroy -var='force_destroy_dataset_bucket=true'