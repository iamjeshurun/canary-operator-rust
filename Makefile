.PHONY: test m1 m2 m3 m4 cluster-down
test:
	cargo test
m1:
	scripts/m1.sh
m2:
	scripts/m2.sh
m3:
	scripts/m3.sh
m4:
	N=$(N) scripts/m4.sh
N ?= 20
cluster-down:
	scripts/cluster.sh down
