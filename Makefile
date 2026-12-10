.PHONY: test m1 cluster-down
test:
	cargo test
m1:
	scripts/m1.sh
cluster-down:
	scripts/cluster.sh down
