PROJECT_ID ?= forbes-advisor-de-l3
REGION ?= us-central1
DATE ?= $(shell date -u -d "yesterday" +%Y-%m-%d)

.PHONY: deploy test replay delete-customer teardown

deploy:
	cd infra && terraform init && terraform apply -auto-approve

test:
	python3 -m pytest -v tests/test_orders_extractor.py

replay:
	gcloud run jobs execute orders-extractor --region=$(REGION) --update-env-vars="LOGICAL_DATE=$(DATE),WINDOW_HOURS=24,PAGE_SIZE=500,FAIL_AFTER_PAGE=0" --wait
	gcloud dataproc clusters create ecom-replay --region=$(REGION) --single-node --master-machine-type=e2-standard-4 --master-boot-disk-size=50 --subnet=ecom-subnet --no-address --service-account=sa-spark@$(PROJECT_ID).iam.gserviceaccount.com --max-idle=10m
	gcloud dataproc jobs submit pyspark gs://$(PROJECT_ID)-artifacts/spark/transform.py --cluster=ecom-replay --region=$(REGION) --py-files=gs://$(PROJECT_ID)-artifacts/spark/contracts_validator.py --files=$$(gcloud storage ls gs://$(PROJECT_ID)-artifacts/contracts/*.yaml | paste -sd, -) -- --project-id=$(PROJECT_ID) --target-date=$(DATE) --lookback-days=7 --run-id=replay-$(DATE) --landing-bucket=$(PROJECT_ID)-landing --raw-bucket=$(PROJECT_ID)-raw --processed-bucket=$(PROJECT_ID)-processed --quarantine-bucket=$(PROJECT_ID)-quarantine --contracts-dir=.
	gcloud dataproc clusters delete ecom-replay --region=$(REGION) --quiet
	python3 sql/load_and_run.py --project-id=$(PROJECT_ID) --target-date=$(DATE) --run-id=replay-$(DATE) --policy-tag-id=$$(terraform -chdir=infra output -raw policy_tag_id)

delete-customer:
	python3 sql/delete_customer.py --project-id=$(PROJECT_ID) --customer-id=$(CUSTOMER_ID)

teardown:
	cd infra && terraform destroy -auto-approve
