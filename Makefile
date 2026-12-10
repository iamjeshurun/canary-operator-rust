.PHONY: test m1 m2 m3 cluster-down
test:
	cargo test
m1:
	scripts/m1.sh
m2:
	scripts/m2.sh
m3:
	scripts/m3.sh
cluster-down:
	scripts/cluster.sh down
