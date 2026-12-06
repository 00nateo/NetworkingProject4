# CS 4254 Project 4 -- nothing to compile (Python 3).  Optional shortcuts:
#   make test    = python3 test.py         (the test suite)
#   make check   = one perfect-network and one lossy transfer
test:
	python3 test.py

check:
	python3 run.py --size medium
	python3 run.py --size medium --drop 20 --duplicate 10

.PHONY: test check
